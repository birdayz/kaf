//! Schema Registry REST client (Confluent API; Redpanda, Karapace, Apicurio ccompat).
//!
//! Retries rate limits, connection errors and non-DELETE 5xx responses with
//! backoff and failover. Never retry a DELETE whose outcome is uncertain.
//! Each client retains the first accepted global GUID writer. Disputes invalidate
//! context-local ID and numbered version reads. Deleting a version or subject
//! invalidates the affected version pins, not the protection learned from them.

mod identity;
mod inspection;
mod mutation;
mod owners;
mod types;
mod writer;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use reqwest::{Method, StatusCode, Url};
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(crate) use identity::TypedWriter;
use identity::{Fingerprint, GuidAuthority};
pub use inspection::{SchemaDetails, SchemaInspection};
use mutation::Operation;
pub use mutation::{DeleteDisposition, DeleteError};
pub use types::*;
pub use writer::WriterChecks;
pub(crate) use writer::same_bindings;

use crate::contract::Contract;
use crate::subject::{DEFAULT_CONTEXT, Subject, Version, parse_context};
use crate::wire::SchemaId;

/// Default timeout of a single request. The overall bound is [`DEFAULT_DEADLINE`].
/// A DELETE that times out waiting for a response is not retried.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default overall deadline of one operation, retries included (the global
/// `--timeout` default).
pub const DEFAULT_DEADLINE: Duration = Duration::from_secs(30);
/// Default number of retries for 429/5xx/connection errors. For DELETE,
/// this covers only 429 and connection establishment failures, not 5xx.
pub const DEFAULT_RETRIES: u32 = 3;

const CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";
const ACCEPT: &str = "application/vnd.schemaregistry.v1+json, application/vnd.schemaregistry+json; q=0.9, application/json; q=0.5";
/// References deeper than this are treated as cycles.
const MAX_REFERENCE_DEPTH: usize = 32;
const MAX_REFERENCES: usize = 1024;
const MAX_REFERENCE_BYTES: usize = 8 * 1024 * 1024;

/// A failure resolving local bindings. Keep the requested subject for a
/// failed top-level latest lookup so callers can offer a context-specific hint.
#[derive(Debug, thiserror::Error)]
#[error("{source}")]
pub struct ReferenceError {
    pub latest: Option<Subject>,
    pub source: RegistryError,
}

impl From<RegistryError> for ReferenceError {
    fn from(source: RegistryError) -> Self {
        Self {
            latest: None,
            source,
        }
    }
}

/// Count edges before expanding the DFS stack, and charge each document
/// before copying it. One subject version can have many import names.
#[derive(Clone, Default)]
pub(crate) struct ReferenceBudget {
    count: usize,
    bytes: usize,
}

impl ReferenceBudget {
    pub(crate) fn charge(&mut self, count: usize, bytes: usize) -> Result<(), RegistryError> {
        self.count = self.count.saturating_add(count);
        self.bytes = self.bytes.saturating_add(bytes);
        if self.count > MAX_REFERENCES || self.bytes > MAX_REFERENCE_BYTES {
            return Err(RegistryError::ReferenceLimit);
        }
        Ok(())
    }

    fn binding(&mut self, r: &Reference, context: &str) -> Result<Subject, RegistryError> {
        self.charge(0, context.len() + r.name.len() + r.subject.len())?;
        // Validate before a malformed name can alias a previously seen
        // dependency and bypass the checks in fetch_version.
        Subject::parse_checked(&r.subject, Some(context)).map_err(RegistryError::Config)
    }

    fn edges(&mut self, refs: &[Reference], context: &str) -> Result<(), RegistryError> {
        self.charge(refs.len(), 0)?;
        for r in refs {
            self.binding(r, context)?;
        }
        Ok(())
    }
}

// Edge, owner context, depth, and a document for postorder processing.
type ReferenceStep = (Reference, String, usize, Option<Arc<SubjectVersionInfo>>);

struct SeenReference {
    info: Arc<SubjectVersionInfo>,
    numbered: bool,
    // During preflight a GET can finish with some descendants still on
    // their POST-only pins. Only a complete subtree can feed the compiler.
    materialized: bool,
}

// Both the local preflight and the provider walk visit edges in DFS order.
// Fetch/compile each binding only once, but check the *longest* path through
// a shared subgraph even when its first visit was via a shortcut.
#[derive(Default)]
struct ReferenceWalk {
    budget: ReferenceBudget,
    stack: Vec<ReferenceStep>,
    path: Vec<(VersionKey, usize)>,
    heights: HashMap<VersionKey, usize>,
}

impl ReferenceWalk {
    fn expand(
        &mut self,
        refs: &[Reference],
        context: &str,
        depth: usize,
    ) -> Result<(), RegistryError> {
        self.budget.edges(refs, context)?;
        self.queue(refs, context, depth);
        Ok(())
    }

    // Only queue an edge list already charged to this walk.
    fn queue(&mut self, refs: &[Reference], context: &str, depth: usize) {
        self.stack.extend(
            refs.iter()
                .rev()
                .map(|r| (r.clone(), context.to_owned(), depth, None)),
        );
    }

    // Called on entry, never on a postorder step. Close finished subtrees
    // before visiting the next sibling; height is zero for a leaf.
    fn enter(&mut self, key: &VersionKey, depth: usize) -> Result<bool, RegistryError> {
        while self.path.len() > depth {
            let (finished, height) = self.path.pop().unwrap();
            self.heights.insert(finished, height);
            if let Some((_, parent)) = self.path.last_mut() {
                *parent = (*parent).max(height + 1);
            }
        }
        let known = self.heights.get(key).copied();
        let height = known.unwrap_or(0);
        if depth + height > MAX_REFERENCE_DEPTH
            || self.path.iter().any(|(ancestor, _)| ancestor == key)
        {
            return Err(RegistryError::ReferenceDepth(key.0.clone()));
        }
        self.path.push((key.clone(), height));
        Ok(known.is_none())
    }
}

/// Validate a local writer's known dependency tree before a migration. The
/// resolver returns source bindings, not relocated ones. Missing versions are
/// external leaves: their pins still participate in Protobuf name checks.
pub fn validate_local_references<'a>(
    owner: &Subject,
    kind: SchemaType,
    references: &[Reference],
    find: impl Fn(&Subject, i32) -> Option<(SchemaType, &'a [Reference])>,
) -> Result<(), RegistryError> {
    owner.validate().map_err(RegistryError::Config)?;
    let mut walk = ReferenceWalk::default();
    let mut imports = ProtobufImports::default();
    walk.expand(references, &owner.context, 0)?;
    check_pins(references).map_err(|msg| RegistryError::Config(msg.into()))?;
    while let Some((r, context, depth, _)) = walk.stack.pop() {
        let child = Subject::parse(&r.subject, Some(&context));
        if kind == SchemaType::Protobuf {
            imports
                .bind(&r.name, &child, r.version)
                .map_err(RegistryError::Config)?;
        }
        if !walk.enter(&(child.qualified(), r.version), depth)? {
            continue;
        }
        if let Some((actual, children)) = find(&child, r.version) {
            if actual != kind {
                return Err(RegistryError::Config(format!(
                    "wrong dependency type for {child}@{}: expected {kind}, got {actual}",
                    r.version
                )));
            }
            walk.expand(children, &child.context, depth + 1)?;
            check_pins(children).map_err(|msg| RegistryError::Config(msg.into()))?;
        }
    }
    Ok(())
}

/// How to authenticate against the registry.
#[derive(Clone, Default)]
pub enum RegistryAuth {
    #[default]
    None,
    Basic {
        username: String,
        password: String,
    },
    /// Static bearer token. `logical_cluster` and `identity_pool` become the
    /// Confluent Cloud headers `target-sr-cluster` / `Confluent-Identity-Pool-Id`.
    Bearer {
        token: String,
        logical_cluster: Option<String>,
        identity_pool: Option<String>,
    },
    /// OAuth 2.0 client credentials: tokens are fetched from the token endpoint,
    /// cached until shortly before they expire and refreshed on a 401.
    OAuth(OAuthConfig),
    /// A bearer token asked for per request from a source that refreshes it
    /// (a provider's login, RFC 0011; audit S4).
    BearerSource(BearerSource),
}

type BearerFetch =
    dyn Fn() -> futures::future::BoxFuture<'static, Result<String, String>> + Send + Sync;

/// Gives a valid bearer token per call; the error says what to run.
#[derive(Clone)]
pub struct BearerSource(std::sync::Arc<BearerFetch>);

impl BearerSource {
    pub fn new(
        fetch: impl Fn() -> futures::future::BoxFuture<'static, Result<String, String>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self(std::sync::Arc::new(fetch))
    }

    pub async fn token(&self) -> Result<String, String> {
        (self.0)().await
    }
}

/// OAuth client credentials settings (Confluent Cloud, Keycloak, Okta, ...).
#[derive(Clone)]
pub struct OAuthConfig {
    pub token_url: String,
    pub client_id: String,
    pub client_secret: String,
    pub scope: Option<String>,
    /// Confluent Cloud headers `target-sr-cluster` / `Confluent-Identity-Pool-Id`.
    pub logical_cluster: Option<String>,
    pub identity_pool: Option<String>,
}

impl fmt::Debug for RegistryAuth {
    // Never print secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RegistryAuth::None => f.write_str("None"),
            RegistryAuth::Basic { username, .. } => write!(f, "Basic({username}, ***)"),
            RegistryAuth::Bearer { .. } => f.write_str("Bearer(***)"),
            RegistryAuth::OAuth(o) => write!(f, "OAuth({}, ***)", o.client_id),
            RegistryAuth::BearerSource(_) => f.write_str("BearerSource(***)"),
        }
    }
}

/// TLS settings for HTTPS registries. The OS trust store and Mozilla roots are
/// always trusted; `ca_file` adds more.
#[derive(Clone, Debug, Default)]
pub struct RegistryTls {
    pub ca_file: Option<PathBuf>,
    /// CA bundle held in memory (e.g. from a `k8s-secret:` reference); added
    /// next to `ca_file`.
    pub ca_pem: Option<Vec<u8>>,
    pub cert_file: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
    pub insecure: bool,
}

/// A SOCKS5 proxy (e.g. kaf's tunnel, RFC 0007) the registry is reached
/// through. Host names are resolved by the proxy.
#[derive(Clone)]
pub struct RegistryProxy {
    /// `host:port`.
    pub address: String,
    pub credentials: Option<(String, String)>,
}

impl fmt::Debug for RegistryProxy {
    // Never print secrets.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryProxy")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

/// Called with a one-line message whenever a request is about to be retried,
/// so front ends can show progress (e.g. on stderr when it is a terminal).
#[derive(Clone)]
pub struct RetryNotice(pub Arc<dyn Fn(&str) + Send + Sync>);

impl fmt::Debug for RetryNotice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RetryNotice")
    }
}

/// Everything needed to talk to a registry.
#[derive(Clone)]
pub struct RegistryConfig {
    /// One or more base URLs (comma-separated in config); tried in order.
    pub urls: Vec<String>,
    pub auth: RegistryAuth,
    pub tls: RegistryTls,
    /// Timeout of one request.
    pub timeout: Duration,
    /// Overall deadline of one operation: no request or retry outlasts it.
    pub deadline: Duration,
    pub retries: u32,
    /// Told about retries.
    pub on_retry: Option<RetryNotice>,
    /// Context used for schema ID lookups first (then the default context).
    pub context: String,
    /// Reach the registry through this SOCKS5 proxy.
    pub proxy: Option<RegistryProxy>,
}

impl fmt::Debug for RegistryConfig {
    // URLs may carry user info.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryConfig")
            .field(
                "urls",
                &self
                    .urls
                    .iter()
                    .map(|u| redact_url_text(u))
                    .collect::<Vec<_>>(),
            )
            .field("auth", &self.auth)
            .field("tls", &self.tls)
            .field("timeout", &self.timeout)
            .field("deadline", &self.deadline)
            .field("retries", &self.retries)
            .field("on_retry", &self.on_retry)
            .field("context", &self.context)
            .field("proxy", &self.proxy)
            .finish()
    }
}

impl RegistryConfig {
    /// A config for `url` (may be a comma-separated list) without auth.
    pub fn new(url: &str) -> Self {
        Self {
            urls: url
                .split(',')
                .map(|u| u.trim().to_string())
                .filter(|u| !u.is_empty())
                .collect(),
            auth: RegistryAuth::None,
            tls: RegistryTls::default(),
            timeout: DEFAULT_TIMEOUT,
            deadline: DEFAULT_DEADLINE,
            retries: DEFAULT_RETRIES,
            on_retry: None,
            context: DEFAULT_CONTEXT.to_string(),
            proxy: None,
        }
    }
}

/// Registry errors keep the HTTP status and registry error code.
#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("schema registry: {message} (HTTP {status}{}){}", code.map(|c| format!(", error {c}")).unwrap_or_default(), hint(*status))]
    Api {
        status: u16,
        code: Option<i64>,
        message: String,
        url: String,
    },
    #[error(
        "cannot reach schema registry at {url}: {message}; check schema-registry-url and that the registry is running"
    )]
    Transport { url: String, message: String },
    #[error(
        "cannot get an OAuth token from {url}: {message}; check client-id, client-secret and token-url in the schema-registry config"
    )]
    OAuth { url: String, message: String },
    #[error("unexpected response from schema registry at {url}: {message}")]
    InvalidResponse { url: String, message: String },
    #[error("no token for the schema registry: {message}")]
    Token { message: String },
    #[error(
        "GUID schema IDs are not supported by this registry ({url}); GUIDs need Confluent Platform 8+ or Confluent Cloud"
    )]
    GuidUnsupported { url: String },
    #[error("invalid schema registry configuration: {0}")]
    Config(String),
    #[error(
        "schema references form a cycle or are nested deeper than {MAX_REFERENCE_DEPTH} levels at {0}"
    )]
    ReferenceDepth(String),
    #[error(
        "schema dependencies exceed the limit of {MAX_REFERENCES} references or {MAX_REFERENCE_BYTES} expanded bytes; reduce the number or size of references"
    )]
    ReferenceLimit,
    #[error("conflicting writers for destination {0}; check the registry and context")]
    WriterConflict(String),
    #[error(
        "cannot compile writer for {0} to verify the registry response; check the schema and references"
    )]
    WriterCompilation(String),
    // A GET failure during preflight or normalization is not a POST miss.
    #[error("cannot resolve a reference to verify the schema: {0}")]
    WriterReference(#[source] Box<RegistryError>),
}

fn hint(status: u16) -> &'static str {
    match status {
        401 => "; check schema-registry-credentials (or schema-registry.auth) for this cluster",
        403 => "; the credentials are valid but lack permission for this operation",
        _ => "",
    }
}

impl RegistryError {
    /// The registry error code (e.g. 40401 subject not found), if any.
    pub fn error_code(&self) -> Option<i64> {
        match self {
            RegistryError::Api { code, .. } => *code,
            RegistryError::WriterReference(e) => e.error_code(),
            _ => None,
        }
    }

    pub fn status(&self) -> Option<u16> {
        match self {
            RegistryError::Api { status, .. } => Some(*status),
            RegistryError::WriterReference(e) => e.status(),
            _ => None,
        }
    }

    /// True only when the requested operation itself returned HTTP 404.
    /// Unlike [`Self::status`], this excludes a 404 while resolving a writer's
    /// dependency: the prerequisite failed, not the original lookup.
    pub fn is_not_found(&self) -> bool {
        matches!(self, RegistryError::Api { status: 404, .. })
    }

    /// Only a missing subject can stand for an empty active version list when
    /// reading soft-deleted history. A missing version or route is not evidence
    /// that every version was deleted.
    pub fn is_subject_not_found(&self) -> bool {
        self.is_not_found() && self.error_code() == Some(40401)
    }

    /// Only a missing schema ID warrants trying the default context. A
    /// generic 404 can mean this registry does not support contexts at all.
    pub fn is_schema_not_found(&self) -> bool {
        self.is_not_found() && self.error_code() == Some(40403)
    }

    /// A POST to /subjects/{subject} can miss either the subject or the
    /// schema. Only these replies justify registering a new version. A 404
    /// from a proxy or a missing version is a failed lookup, not a miss.
    pub fn is_lookup_miss(&self) -> bool {
        self.is_subject_not_found() || self.is_schema_not_found()
    }

    /// True for authentication/authorization failures.
    pub fn is_auth(&self) -> bool {
        matches!(self.status(), Some(401 | 403))
    }

    /// Distinguish an unverified writer from an unavailable optional version.
    pub fn is_writer_error(&self) -> bool {
        matches!(
            self,
            Self::WriterConflict(_) | Self::WriterCompilation(_) | Self::WriterReference(_)
        )
    }
}

/// Protobuf imports share one filename namespace across the entire graph.
/// Even identical source text can have different pinned children.
#[derive(Default)]
pub(crate) struct ProtobufImports(HashMap<String, (Subject, i32)>);

impl ProtobufImports {
    pub(crate) fn bind(
        &mut self,
        name: &str,
        subject: &Subject,
        version: i32,
    ) -> Result<(), String> {
        if let Some((owner, pin)) = self.0.get(name) {
            if owner != subject || *pin != version {
                return Err(
                    "ambiguous Protobuf import; bind each filename to a single subject version"
                        .into(),
                );
            }
        } else {
            self.0.insert(name.into(), (subject.clone(), version));
        }
        Ok(())
    }
}

// Only file selectors can use latest. On the wire an ID or GUID must
// identify the same dependency tree every time a reader compiles it.
fn check_pins(references: &[Reference]) -> Result<(), &'static str> {
    if references.iter().any(|r| r.version <= 0) {
        return Err(
            "expected a positive schema reference version; pin each dependency to a numbered version",
        );
    }
    Ok(())
}

impl NewSchema {
    /// Reject ambiguous subjects before even a lookup can send this schema to
    /// a different context. Bare references inherit the owner's context.
    pub fn validate_subjects(&self, owner: &Subject) -> Result<(), String> {
        owner.validate()?;
        check_pins(&self.references)?;
        let mut imports = ProtobufImports::default();
        for r in &self.references {
            let subject = Subject::parse_checked(&r.subject, Some(&owner.context))?;
            if self.schema_type == SchemaType::Protobuf {
                imports.bind(&r.name, &subject, r.version)?;
            }
        }
        Ok(())
    }
}

/// A referenced schema, resolved recursively.
#[derive(Clone, Debug)]
pub struct ResolvedReference {
    /// Import name as written in the referencing schema.
    pub name: String,
    pub subject: Subject,
    pub info: Arc<SubjectVersionInfo>,
}

struct CachedVersion {
    info: Arc<SubjectVersionInfo>,
    writer: Fingerprint,
    response_bytes: usize,
    // Latest establishes an identity to check, not a hit for an explicit pin.
    numbered: bool,
}

// A subject delete detaches the whole generation. A conflict or single
// deletion fences only that version, even if a pending latest GET or POST
// did not know which number it was going to return.
type SubjectSlots = Mutex<VersionStore>;
type SubjectVersions = Arc<SubjectSlots>;

// Evidence for fencing in-flight latest checks, never a cache hit. Only
// active latest GETs and active version lists identify the actual head.
#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum ActiveHead {
    #[default]
    Unknown,
    Empty,
    Exact(i32),
    AtLeast(i32),
}

// A lookup, registration or latest GET may not know its number until the
// reply or a follow-up lookup. A later list restoring a number cannot undo
// an omission: that number could now belong to a different writer.
#[derive(Debug)]
enum PendingNumbers {
    Except(HashSet<i32>),
    Only(Arc<HashSet<i32>>),
}

impl Default for PendingNumbers {
    fn default() -> Self {
        Self::Except(HashSet::new())
    }
}

impl PendingNumbers {
    fn is_empty(&self) -> bool {
        matches!(self, Self::Only(active) if active.is_empty())
    }

    fn allows(&self, n: i32) -> bool {
        match self {
            Self::Except(missing) => !missing.contains(&n),
            Self::Only(active) => active.contains(&n),
        }
    }

    fn remove(&mut self, n: i32) {
        match self {
            Self::Except(missing) => {
                missing.insert(n);
            }
            Self::Only(active) => {
                Arc::make_mut(active).remove(&n);
            }
        }
    }

    fn retain(&mut self, active: &Arc<HashSet<i32>>) {
        match self {
            Self::Except(missing) if missing.is_empty() => *self = Self::Only(active.clone()),
            Self::Except(missing) => {
                *self = Self::Only(Arc::new(active.difference(missing).copied().collect()));
            }
            Self::Only(known) => Arc::make_mut(known).retain(|n| active.contains(n)),
        }
    }
}

struct PendingRead {
    publication: u64,
    latest: bool,
    numbers: Weak<Mutex<PendingNumbers>>,
    // A registration keeps this watch through ID-only recovery. Revoking
    // its lease also expires any file writer using the same proof.
    lease: Option<Arc<()>>,
}

#[derive(Default)]
struct VersionStore {
    entries: HashMap<i32, VersionIdentity>,
    // A referenced number can be deleted before its first GET or POST.
    unobserved: HashMap<i32, Unobserved>,
    // Separate from invalidations: a new publication protects its slot from
    // older negative reads, but does not revoke compatible command pins.
    publication: u64,
    reads: Vec<PendingRead>,
    head: ActiveHead,
    // Registrations and active reads can change latest without invalidating
    // existing numbered writers.
    head_revision: u64,
    revision: u64,
    changes: HashMap<i32, (u64, VersionChange)>,
}

#[derive(Clone, Copy)]
enum VersionChange {
    Deleted,
    ConflictingGets,
    ConflictingPost,
}

impl VersionStore {
    fn registration_changed(&mut self) {
        self.head_revision += 1;
        self.head = ActiveHead::Unknown;
    }

    fn observe_latest(&mut self, latest: Option<i32>) {
        let next = latest.map_or(ActiveHead::Empty, ActiveHead::Exact);
        // Even AtLeast(n) -> Exact(n) can reveal the loss of a higher head.
        if self.head != next {
            self.head_revision += 1;
        }
        self.head = next;
    }

    // A higher lower bound can contradict a pending latest result, even a
    // 40401 on the first observation. Older active siblings change nothing.
    fn observe_active_version(&mut self, version: i32) {
        if matches!(self.head, ActiveHead::Exact(n) | ActiveHead::AtLeast(n) if n >= version) {
            return;
        }
        self.head_revision += 1;
        self.head = ActiveHead::AtLeast(version);
    }

    fn published(&mut self, number: i32) {
        self.publication += 1;
        self.entries
            .get_mut(&number)
            .expect("published version")
            .publication = self.publication;
    }

    fn unobserved(&mut self, number: i32) -> &Unobserved {
        let pending = &mut self.unobserved;
        if pending.len() == pending.capacity() {
            pending.retain(|_, slot| Arc::weak_count(&slot.dependency) != 0);
        }
        pending.entry(number).or_default()
    }

    // An active list can omit a number while its first GET or explicit
    // compatibility check is on the wire. Share the cold dependency fence.
    fn watch(&mut self, number: i32) -> Option<Weak<()>> {
        (!self.entries.contains_key(&number))
            .then(|| Arc::downgrade(&self.unobserved(number).dependency))
    }

    fn watch_unknown(
        &mut self,
        latest: bool,
        lease: Option<Arc<()>>,
    ) -> Arc<Mutex<PendingNumbers>> {
        if self.reads.len() == self.reads.capacity() {
            self.reads.retain(|read| read.numbers.strong_count() != 0);
        }
        let numbers = Arc::default();
        self.reads.push(PendingRead {
            publication: self.publication,
            latest,
            numbers: Arc::downgrade(&numbers),
            lease,
        });
        numbers
    }

    // Always take a read's lock under the store lock. Never let a delayed
    // absence reach a read that already started from a newer publication.
    fn narrow_reads(
        &mut self,
        publication: u64,
        removed: &[i32],
        mut narrow: impl FnMut(bool, &mut PendingNumbers),
    ) {
        self.reads.retain_mut(|read| {
            let Some(numbers) = read.numbers.upgrade() else {
                return false;
            };
            if read.publication <= publication {
                let mut numbers = lock(&numbers);
                // Only the loss of a number this read could still be (or an
                // exhausted set) revokes it; an excluded sibling does not.
                let owner_removed = removed.iter().any(|&n| numbers.allows(n));
                narrow(read.latest, &mut numbers);
                if owner_removed || numbers.is_empty() {
                    read.lease = None;
                }
            }
            true
        });
    }

    fn changed(&self, number: i32, since: u64) -> Option<VersionChange> {
        let &(revision, change) = self.changes.get(&number)?;
        (revision > since).then_some(change)
    }

    fn invalidate(&mut self, number: i32, change: VersionChange) {
        for read in &mut self.reads {
            let possible = read
                .numbers
                .upgrade()
                .is_none_or(|numbers| lock(&numbers).allows(number));
            if possible {
                read.lease = None;
            }
        }
        self.invalidate_number(number, change);
    }

    fn invalidate_number(&mut self, number: i32, change: VersionChange) {
        self.revision += 1;
        if matches!(self.head, ActiveHead::Exact(n) | ActiveHead::AtLeast(n) if n == number) {
            self.head_revision += 1;
            self.head = ActiveHead::Unknown;
        }
        self.changes.insert(number, (self.revision, change));
        self.unobserved.remove(&number);
        match change {
            // Preserve the original submission for a corrected first GET,
            // or the verified GET a rejected POST tried to contradict.
            VersionChange::ConflictingPost => {
                if let Some(identity) = self.entries.get_mut(&number) {
                    identity.slot = Arc::new(());
                    identity.dependency = Arc::new(());
                    // A verified GET stays an owner of its GUID. A rejected
                    // submission that nothing verified is no owner at all.
                    if identity.cached.is_none() {
                        identity.withdraw_guid();
                    }
                }
            }
            VersionChange::Deleted | VersionChange::ConflictingGets => {
                self.entries.remove(&number);
            }
        }
    }
}

#[derive(Clone)]
struct VersionRequest {
    owners: Arc<owners::OwnerLists>,
    owner_revision: u64,
    owner_name: Arc<str>,
    unknown: Option<Arc<Mutex<PendingNumbers>>>,
    // Registration and recovery share the same per-publication lease.
    unversioned: Option<Weak<()>>,
    versions: SubjectVersions,
    attached: Weak<()>,
    revision: u64,
    publication: u64,
    head_revision: u64,
}

impl VersionRequest {
    fn change(&self, versions: &VersionStore, number: i32) -> Option<VersionChange> {
        // A live lease excludes removals from older reads. A current
        // omission can still rule out a cold number without retiring a slot.
        if !self
            .unversioned
            .as_ref()
            .is_some_and(|lease| lease.strong_count() != 0)
            && let Some(change) = versions.changed(number, self.revision)
        {
            return Some(change);
        }
        self.unknown
            .as_ref()
            .is_some_and(|read| !lock(read).allows(number))
            .then_some(VersionChange::Deleted)
    }

    fn changed_without_number(&self, versions: &VersionStore) -> bool {
        match &self.unversioned {
            Some(lease) => lease.strong_count() == 0,
            None => versions.revision != self.revision,
        }
    }

    fn current(&self, versions: &VersionStore, number: i32) -> bool {
        self.attached.strong_count() != 0 && self.change(versions, number).is_none()
    }

    // An absence can only revoke observations that predate its request.
    // Reconcile per number: a new sibling does not refresh the missing slot.
    fn can_remove(&self, versions: &VersionStore, n: i32) -> bool {
        self.current(versions, n)
            && versions
                .entries
                .get(&n)
                .is_none_or(|v| v.publication <= self.publication)
    }

    fn record_list(&self, versions: &mut VersionStore, active: &[i32]) {
        if self.attached.strong_count() == 0 {
            return;
        }
        let mut all = None;
        self.list_owners(versions, active, &mut all);
        let mut missing: HashSet<_> = versions
            .entries
            .keys()
            .copied()
            .chain(
                versions
                    .unobserved
                    .iter()
                    .filter_map(|(&n, slot)| (Arc::weak_count(&slot.dependency) != 0).then_some(n)),
            )
            .collect();
        for n in active {
            missing.remove(n);
        }
        // A refresh of the same head need not have changed head_revision.
        // Do not replace it with an older list that omitted that publication.
        let refreshed_head = matches!(versions.head, ActiveHead::Exact(n) | ActiveHead::AtLeast(n)
            if missing.contains(&n) && !self.can_remove(versions, n));
        let latest = active.iter().copied().max();
        if self.head_revision == versions.head_revision && !refreshed_head {
            versions.observe_latest(latest);
            versions.publication += 1;
        }
        missing.retain(|&n| self.can_remove(versions, n));
        // A sibling may have changed the head during the list request.
        // That does not undo the omission for an older outstanding read.
        let mut head = None;
        let removed: Vec<i32> = missing.iter().copied().collect();
        versions.narrow_reads(self.publication, &removed, |latest_only, numbers| {
            numbers.retain(if latest_only {
                head.get_or_insert_with(|| Arc::new(latest.into_iter().collect()))
            } else {
                all.get_or_insert_with(|| Arc::new(active.iter().copied().collect()))
            });
        });
        for number in missing {
            versions.invalidate_number(number, VersionChange::Deleted);
        }
    }

    fn observe_miss(&self, error: &RegistryError, requested: Option<Version>) {
        self.record_miss(&mut lock(&self.versions), error, requested);
    }

    fn record_miss(
        &self,
        versions: &mut VersionStore,
        error: &RegistryError,
        requested: Option<Version>,
    ) {
        if error.is_subject_not_found() {
            self.record_list(versions, &[]);
            return;
        }
        // A missing number only contradicts that head. Never turn a
        // missing schema, route, or latest alias into an empty subject.
        if !error.is_not_found() || !matches!(error.error_code(), Some(40402 | 40406)) {
            return;
        }
        if let Some(Version::Number(n)) = requested {
            self.record_missing_number(versions, n);
        } else if requested == Some(Version::Latest) && self.head_revision == versions.head_revision
        {
            versions.head = ActiveHead::Unknown;
            versions.head_revision += 1;
        }
    }

    /// Retires what this request's absence of `n` can contradict. `None`: the
    /// absence is stale or detached and changed nothing; `Some(rotated)`: it
    /// applied, and `rotated` says whether the owner lists were already retired.
    fn record_missing_number(&self, versions: &mut VersionStore, n: i32) -> Option<bool> {
        if !self.can_remove(versions, n) {
            return None;
        }
        let removed = self.removed_owners(n);
        let pending = versions
            .unobserved
            .get(&n)
            .is_some_and(|slot| Arc::weak_count(&slot.dependency) != 0);
        let removed_slot = pending || versions.entries.contains_key(&n);
        let gone: &[i32] = if removed_slot { &[n] } else { &[] };
        versions.narrow_reads(self.publication, gone, |_, numbers| numbers.remove(n));
        if removed_slot {
            versions.invalidate_number(n, VersionChange::Deleted);
        } else if self.head_revision == versions.head_revision
            && matches!(versions.head, ActiveHead::Exact(head) | ActiveHead::AtLeast(head) if head == n)
        {
            // The known head may come from a list without a cached identity.
            versions.head = ActiveHead::Unknown;
            versions.head_revision += 1;
        }
        Some(removed)
    }
}

#[derive(Default)]
struct SubjectGeneration {
    versions: SubjectVersions,
    attached: Arc<()>,
}

// Only the registry owns the strong tokens. Outstanding reads keep their old
// map alive, but cannot keep a deleted generation or an evicted slot valid.
#[derive(Clone, Debug)]
struct VersionPin {
    attached: Weak<()>,
    slot: Weak<()>,
    // Withdrawal identifies the numbered publication, not the command lease.
    claim: Weak<()>,
    unknown: Option<Arc<Mutex<PendingNumbers>>>,
    versions: Weak<SubjectSlots>,
    context: Arc<str>,
    number: Option<i32>,
    url: String,
}

impl VersionPin {
    // Withdrawal and confirmation apply only to the claim we observed. A
    // later explicit disclosure can establish a new claim on the same slot.
    fn owner<'a>(&self, versions: &'a mut VersionStore) -> Option<&'a mut VersionIdentity> {
        let identity = versions.entries.get_mut(&self.number?)?;
        self.claim
            .ptr_eq(&Arc::downgrade(&identity.claim))
            .then_some(identity)
    }

    fn check(&self) -> Result<(), RegistryError> {
        if self.attached.strong_count() == 0 || self.slot.strong_count() == 0 {
            return Err(self.conflict());
        }
        Ok(())
    }

    fn conflict(&self) -> RegistryError {
        RegistryError::InvalidResponse {
            url: self.url.clone(),
            message: VERSION_CONFLICT.into(),
        }
    }
}

const VERSION_CONFLICT: &str =
    "conflicting writers for the same subject version; check the registry and context";

/// A schema whose references are pinned to exact versions, plus the proof and
/// writers of those dependency reads. Read-only after preparation, so the
/// proof always describes what is sent. Make it with
/// [`RegistryClient::prepare_file`], which does not compile or validate the
/// root schema itself; a workflow that needs that (like the file commands in
/// `kaf-core`) compiles it against the documents `prepare_file` returns.
#[derive(Clone)]
pub struct PreparedSchema {
    schema: NewSchema,
    proof: VersionProof,
    // The resolved dependency closure: its IDs and GUIDs must also hold for
    // the owner's replies, not just stay live.
    dependencies: Vec<ResolvedReference>,
    // Only the client that made this can use it, and only for subjects in
    // the context its references were resolved against.
    client: Weak<()>,
    context: String,
}

impl PreparedSchema {
    /// The pinned schema, for display and compilation. Send it only through
    /// the `*_prepared` methods; there is deliberately no implicit conversion.
    pub fn schema(&self) -> &NewSchema {
        &self.schema
    }
}

// Do not log contract data, proof tokens or client identity.
impl fmt::Debug for PreparedSchema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedSchema")
            .field("schema_type", &self.schema.schema_type)
            .field("context", &self.context)
            .finish_non_exhaustive()
    }
}

/// The exact versions used to compile a writer, including transitive imports.
#[derive(Clone, Debug, Default)]
pub(crate) struct VersionProof {
    root: Option<VersionPin>,
    dependencies: Vec<VersionPin>,
    numeric: Vec<NumericPin>,
}

impl VersionProof {
    pub(crate) fn extend(&mut self, other: Self) {
        self.dependencies.extend(other.root);
        self.dependencies.extend(other.dependencies);
        self.numeric.extend(other.numeric);
    }

    pub(crate) fn check(&self) -> Result<(), RegistryError> {
        for pin in self.root.iter().chain(&self.dependencies) {
            pin.check()?;
        }
        for pin in &self.numeric {
            pin.check()?;
        }
        Ok(())
    }
}

// A version and a numeric GET can independently supply an omitted GUID.
// Keep the numeric generation even for a version that already has a GUID.
#[derive(Clone, Debug)]
struct NumericPin {
    lease: Weak<()>,
    id: i32,
    documents: Arc<NumericDocuments>,
    import: Option<Arc<NumericImport>>,
}

// Accepted spellings already agree as standalone writers. Only JSON can
// distinguish that from import equivalence. Keep a single immutable witness
// and record if any spelling in this revision requires the standalone base.
#[derive(Default, Debug)]
struct NumericDocuments {
    first: OnceLock<NumericWriter>,
    posts: identity::JsonSpellings,
    standalone_only: AtomicBool,
}

#[derive(Debug)]
struct NumericImport {
    context: Arc<str>,
    expected: TypedWriter,
    matches: OnceLock<bool>,
    post_revision: AtomicU64,
}

impl NumericPin {
    fn attach_import(&mut self, context: &Arc<str>, expected: &TypedWriter) {
        self.import = Some(Arc::new(NumericImport {
            context: context.clone(),
            expected: expected.clone(),
            matches: Default::default(),
            post_revision: Default::default(),
        }));
    }

    fn check(&self) -> Result<(), RegistryError> {
        let conflict = || RegistryError::WriterConflict(format!("schema ID {}", self.id));
        if self.lease.strong_count() == 0 {
            return Err(conflict());
        }
        if let Some(import) = &self.import
            && (self.documents.standalone_only.load(Ordering::Acquire)
                || self.documents.first.get().is_some_and(|first| {
                    !import
                        .matches
                        .get_or_init(|| import.expected.matches(&import.context, first.binding()))
                })
                || self.documents.posts.restricts(
                    &import.context,
                    import.expected.binding(),
                    &import.post_revision,
                ))
        {
            return Err(conflict());
        }
        Ok(())
    }
}

// Several live owners can supply a GUID for the same local writer. Never
// make one authoritative for a later version, or let the first hide a conflict.
#[derive(Default, Debug)]
struct VersionGuids {
    revision: AtomicU64,
    owners: Mutex<Vec<GuidOwner>>,
}

impl VersionGuids {
    fn publish(&self, owner: GuidOwner) {
        let mut owners = lock(&self.owners);
        owners.retain(|other| other.active() && !other.claim.ptr_eq(&owner.claim));
        owners.push(owner);
        self.revision.fetch_add(1, Ordering::Release);
    }

    fn withdraw(&self, claim: &Weak<()>) {
        let mut owners = lock(&self.owners);
        let before = owners.len();
        owners.retain(|owner| !owner.claim.ptr_eq(claim));
        if owners.len() != before {
            // Invalidate cached agreement as soon as the owner leaves the
            // list, before the version slot rotates its claim token.
            self.revision.fetch_add(1, Ordering::Release);
        }
    }

    // A provisional owner cannot by itself disprove a bare ID. Resolve
    // imports only if matching a normalized writer could reveal a conflict
    // with another GUID or a cached global writer.
    fn needs_typed(
        &self,
        context: &str,
        schema: &Schema,
        authoritative: Option<Uuid>,
        global_conflict: impl Fn(Uuid) -> bool,
    ) -> bool {
        if schema.references.is_empty() || schema.schema_type == SchemaType::Json {
            return false;
        }
        let inspected = WriterEvidence {
            kind: Some(schema.schema_type),
            text: Some(&schema.schema),
            references: Some(&schema.references),
        };
        let mut candidate = authoritative;
        let mut multiple = false;
        let mut unverified = false;
        for owner in lock(&self.owners).iter() {
            if Some(owner.guid) == authoritative {
                continue;
            }
            match owner.compare(|binding| inspected.compare(context, binding)) {
                None | Some(mutation::Disclosure::Conflict) => continue,
                Some(mutation::Disclosure::Unverified) => unverified = true,
                Some(_) => {}
            }
            multiple |= candidate
                .replace(owner.guid)
                .is_some_and(|g| g != owner.guid);
            if unverified && multiple {
                return true;
            }
        }
        unverified && candidate.is_some_and(global_conflict)
    }
}

#[derive(Clone, Debug)]
enum OwnerDocument {
    Get(Weak<SubjectVersionInfo>),
    Post(Weak<VersionObservation>),
}

impl OwnerDocument {
    fn alive(&self) -> bool {
        match self {
            Self::Get(get) => get.strong_count() != 0,
            Self::Post(post) => post.strong_count() != 0,
        }
    }
}

#[derive(Clone, Debug)]
struct GuidOwner {
    document: OwnerDocument,
    guid: Uuid,
    attached: Weak<()>,
    claim: Weak<()>,
}

impl GuidOwner {
    fn active(&self) -> bool {
        // A pending request can keep a detached subject's slots alive.
        self.attached.strong_count() != 0 && self.claim.strong_count() != 0 && self.document.alive()
    }

    // A POST without text only gives us a provisional binding. Compare it
    // to the actual codec's writer and pinned imports, never promote it to
    // an ID result. Borrow documents only while the version is live.
    fn compare<T>(&self, compare: impl FnOnce((SchemaType, &str, &[Reference])) -> T) -> Option<T> {
        if !self.active() {
            return None;
        }
        match &self.document {
            OwnerDocument::Get(get) => get
                .upgrade()
                .map(|doc| compare((doc.schema_type, &doc.schema, &doc.references))),
            OwnerDocument::Post(post) => post
                .upgrade()
                .map(|doc| compare((doc.schema_type, &doc.schema, &doc.references))),
        }
    }
}

#[derive(Debug)]
struct ObservedGuid {
    versions: Arc<VersionGuids>,
    context: Arc<str>,
    writer: TypedWriter,
    cache: Mutex<ObservedCache>,
}

// One witness suffices after all matching owners agreed. Retiring a peer
// cannot change the result; publication and explicit withdrawal bump revision.
#[derive(Debug, Default)]
struct ObservedCache {
    revision: u64,
    witness: Option<GuidOwner>,
}

impl ObservedGuid {
    fn new(versions: Arc<VersionGuids>, context: Arc<str>, writer: TypedWriter) -> Self {
        Self {
            versions,
            context,
            writer,
            cache: Mutex::default(),
        }
    }

    /// The GUID that the live matching owners agree on (and `known`), if any.
    /// Provisional: never bind it for good, owners can be retired. Failures
    /// are not cached either, since retiring a conflicting owner restores
    /// agreement without a new observation.
    fn value(&self, known: Option<Uuid>) -> Result<Option<Uuid>, RegistryError> {
        let revision = self.versions.revision.load(Ordering::Acquire);
        if revision == 0 {
            return Ok(known);
        }
        let mut cache = lock(&self.cache);
        if cache.revision != revision || cache.witness.as_ref().is_some_and(|w| !w.active()) {
            let owners = lock(&self.versions.owners);
            let mut witness: Option<&GuidOwner> = None;
            for owner in owners.iter() {
                if owner.compare(|doc| self.writer.matches(&self.context, doc)) != Some(true) {
                    continue;
                }
                if witness.is_some_and(|w| w.guid != owner.guid) {
                    return Err(RegistryError::WriterConflict("schema GUID".into()));
                }
                witness = Some(owner);
            }
            *cache = ObservedCache {
                revision,
                witness: witness.cloned(),
            };
        }
        let Some(owner) = &cache.witness else {
            return Ok(known);
        };
        #[cfg(test)]
        if let Some(publish) = tests::DURING_OWNER_CHECK.take() {
            publish();
        }
        if known.is_some_and(|guid| guid != owner.guid) {
            return Err(RegistryError::WriterConflict("schema GUID".into()));
        }
        Ok(Some(owner.guid))
    }
}

#[derive(Clone, Debug, Default)]
struct GuidEvidence {
    known: Option<Uuid>,
    version: Option<Arc<OnceLock<Uuid>>>,
    numeric: Option<Arc<OnceLock<Uuid>>>,
    observed: Option<Arc<ObservedGuid>>,
}

impl GuidEvidence {
    fn value(&self) -> Result<Option<Uuid>, RegistryError> {
        self.resolve().map(|(guid, _)| guid)
    }

    /// The agreed GUID and whether it rests only on live owner claims
    /// (provisional: it can disappear again when those owners retire).
    fn resolve(&self) -> Result<(Option<Uuid>, bool), RegistryError> {
        let mut guid = self.known;
        for value in self
            .version
            .iter()
            .chain(&self.numeric)
            .filter_map(|cell| cell.get())
        {
            if guid.is_some_and(|prior| prior != *value) {
                return Err(RegistryError::WriterConflict("schema GUID".into()));
            }
            guid = Some(*value);
        }
        // A cell filled during the owner comparison was not checked against
        // these owners. It cannot certify a GUID until the next observation.
        let resolved = match &self.observed {
            Some(watch) => watch.value(guid)?,
            None => guid,
        };
        Ok((resolved, guid.is_none() && resolved.is_some()))
    }
}

// A plan may reconcile new GUID evidence before accepting a reply. This
// cannot replace the original version or numeric revision in VersionProof.
#[derive(Clone)]
enum DependencyWatch {
    Cold(VersionPin),
    Writer {
        evidence: GuidEvidence,
        checked: Option<Uuid>,
        // A numeric disclosure can arrive even after a matching certification.
        pending_writer: Option<NumericPin>,
        global: Option<Arc<GlobalWriter>>,
        url: String,
    },
}

impl DependencyWatch {
    fn attach_global(&mut self, context: &str, typed: TypedWriter) -> Result<(), RegistryError> {
        if let Self::Writer {
            global,
            pending_writer,
            ..
        } = self
        {
            let writer = typed.fingerprint(context)?;
            let context: Arc<str> = context.into();
            if let Some(pin) = pending_writer {
                pin.attach_import(&context, &typed);
            }
            *global = Some(Arc::new(GlobalWriter::new(context, writer, typed)));
        }
        Ok(())
    }

    fn check(
        &self,
        reg: &RegistryClient,
        allow_late: impl FnOnce(Uuid) -> bool,
    ) -> Result<(), RegistryError> {
        match self {
            Self::Cold(pin) => pin.check(),
            Self::Writer {
                evidence,
                checked,
                pending_writer,
                global,
                url,
            } => {
                if let Some(writer) = pending_writer {
                    writer.check()?;
                }
                let current = evidence.value()?;
                if let (Some(writer), Some(guid)) = (global, current) {
                    writer.check(guid, |g| lock(&reg.protected_inputs).watch_global(g))?;
                }
                if current != *checked && !(checked.is_none() && current.is_some_and(allow_late)) {
                    return Err(RegistryError::InvalidResponse {
                        url: url.clone(),
                        message: VERSION_CONFLICT.into(),
                    });
                }
                Ok(())
            }
        }
    }
}

impl RegistryClient {
    fn watch_writer_guid(
        &self,
        context: &str,
        id: i32,
        initial: Option<Uuid>,
        proof: &mut VersionProof,
    ) -> Result<(Option<Uuid>, DependencyWatch), RegistryError> {
        let mut evidence = GuidEvidence {
            known: initial,
            ..Default::default()
        };
        let pin =
            lock(&self.protected_inputs).watch_guid((context.to_owned(), id), &mut evidence)?;
        proof.numeric.push(pin);
        let checked = evidence.value()?;
        let url = format!("{}/schemas/ids/{id}", self.url());
        Ok((
            checked,
            DependencyWatch::Writer {
                evidence,
                checked,
                pending_writer: None,
                global: None,
                url,
            },
        ))
    }
}

impl VersionPin {
    fn codec_identity(
        &self,
        reg: &RegistryClient,
        proof: &mut VersionProof,
        documents: &Arc<[ResolvedReference]>,
    ) -> Result<(i32, GuidEvidence, Option<Fingerprint>, TypedWriter), RegistryError> {
        let slots = self.versions.upgrade().ok_or_else(|| self.conflict())?;
        let mut versions = lock(&slots);
        self.check()?;
        let identity = self
            .number
            .and_then(|n| versions.entries.get_mut(&n))
            .ok_or_else(|| self.conflict())?;
        let writer = identity.writer();
        let typed = TypedWriter::import(identity, documents);
        let mut known = lock(&reg.protected_inputs);
        let (mut guid, mut pin) = identity.evidence(&mut known, &self.context)?;
        known.watch_owners((&self.context, identity.id), &mut guid, &typed);
        pin.attach_import(&self.context, &typed);
        proof.numeric.push(pin);
        Ok((identity.id, guid, writer, typed))
    }
}

// Each local ID fixes one writer and (when known) one GUID. GUIDs are
// global. An import cannot have the root's bindings without forming a cycle,
// so reserve slot zero for the root and compare aliases between imports.
#[derive(Debug)]
struct CodecIdentity {
    local: usize,
    global: GlobalWriter,
    evidence: GuidEvidence,
    bound: OnceLock<Uuid>,
}

// A version claim can observe, never certify, a global writer. Both a held
// codec and a registration plan must notice subsequent confirmations.
#[derive(Debug)]
struct GlobalWriter {
    context: Arc<str>,
    writer: Fingerprint,
    typed: TypedWriter,
    authority: OnceLock<Arc<GuidAuthority>>,
    matches_reply: identity::GuidMatches,
}

impl GlobalWriter {
    fn new(context: Arc<str>, writer: Fingerprint, typed: TypedWriter) -> Self {
        Self {
            context,
            writer,
            typed,
            authority: OnceLock::new(),
            matches_reply: Default::default(),
        }
    }

    fn same_writer(&self, other: &Self) -> bool {
        self.writer == other.writer
            || self
                .typed
                .matches_across(&self.context, &other.context, other.typed.binding())
    }

    // For a provisional GUID: nothing is remembered, since it can change.
    fn check_unbound(
        &self,
        guid: Uuid,
        authority: impl FnOnce(Uuid) -> Arc<GuidAuthority>,
    ) -> Result<(), RegistryError> {
        let fresh = Default::default();
        if !authority(guid).agrees_cached(&self.context, self.writer, &fresh, Some(&self.typed)) {
            return Err(RegistryError::WriterConflict("schema GUID".into()));
        }
        Ok(())
    }

    fn check(
        &self,
        guid: Uuid,
        authority: impl FnOnce(Uuid) -> Arc<GuidAuthority>,
    ) -> Result<(), RegistryError> {
        let global = self.authority.get_or_init(|| authority(guid));
        if !global.agrees_cached(
            &self.context,
            self.writer,
            &self.matches_reply,
            Some(&self.typed),
        ) {
            return Err(RegistryError::WriterConflict("schema GUID".into()));
        }
        Ok(())
    }
}

#[derive(Default, Debug)]
struct CodecAliases {
    ids: Vec<Option<Uuid>>,
    guids: HashMap<Uuid, usize>,
}

#[derive(Debug)]
pub(crate) struct CodecProof {
    versions: VersionProof,
    identities: Vec<CodecIdentity>,
    aliases: Mutex<CodecAliases>,
}

impl CodecProof {
    fn root(&self) -> &GlobalWriter {
        &self.identities[0].global
    }

    fn new(
        reg: &RegistryClient,
        mut versions: VersionProof,
        read: Option<&NumericRead>,
        schema: &Schema,
        context: &str,
        documents: Arc<[ResolvedReference]>,
    ) -> Result<Self, RegistryError> {
        let mut seen = HashSet::new();
        versions
            .dependencies
            .retain(|p| seen.insert((p.attached.as_ptr(), p.slot.as_ptr())));
        versions.dependencies.shrink_to_fit();
        versions.check()?;
        let mut identities = Vec::new();
        let mut locals = HashMap::new();
        // Even a leaf selected by ID can learn an owner GUID after preparation.
        let typed = TypedWriter::new(
            (schema.schema_type, &schema.schema, &schema.references),
            documents.clone(),
            true,
        );
        let known = schema.guid.as_deref().and_then(|s| Uuid::parse_str(s).ok());
        let mut evidence = GuidEvidence {
            known,
            ..Default::default()
        };
        if let Some(read) = read {
            if let Some(pin) = versions.root.as_ref()
                && let Some(number) = pin.number
            {
                let slots = pin.versions.upgrade().ok_or_else(|| pin.conflict())?;
                let mut store = lock(&slots);
                pin.check()?;
                let owner = store
                    .entries
                    .get_mut(&number)
                    .ok_or_else(|| pin.conflict())?;
                evidence.version = Some(owner.guid_cell());
                // This selector has its own version, not a third party's
                // claim. confirm_writer must reconcile an explicit GUID
                // itself so it can protect both aliases on disagreement.
                // Only an omitted GUID needs the extra numeric cell.
                if known.is_none() {
                    let mut inputs = lock(&reg.protected_inputs);
                    let key = read.key();
                    let cached = inputs.cached_guid(&key);
                    let state = inputs.numeric.entry(key).or_default();
                    evidence.numeric = Some(state.watch(cached).value.clone());
                }
            } else {
                lock(&reg.protected_inputs).watch_owners(
                    (&read.context, read.id),
                    &mut evidence,
                    &typed,
                );
            }
        }
        identities.push(CodecIdentity {
            local: 0,
            global: GlobalWriter::new(Arc::from(context), Fingerprint::of(context, schema)?, typed),
            evidence,
            bound: OnceLock::new(),
        });
        let mut proof = VersionProof::default();
        for pin in &versions.dependencies {
            let (id, evidence, writer, typed) = pin.codec_identity(reg, &mut proof, &documents)?;
            if read.is_some_and(|r| r.id == id && r.context == pin.context.as_ref()) {
                return Err(pin.conflict());
            }
            let writer = writer.ok_or_else(|| pin.conflict())?;
            let global = GlobalWriter::new(pin.context.clone(), writer, typed);
            let local = *locals
                .entry((pin.context.clone(), id))
                .or_insert(identities.len());
            if let Some(previous) = identities.get(local)
                && !global.same_writer(&previous.global)
            {
                return Err(pin.conflict());
            }
            identities.push(CodecIdentity {
                local,
                global,
                evidence,
                bound: OnceLock::new(),
            });
        }
        // File plans already carry revision-only pins. Fold those into the
        // corresponding typed checks, never the other way around. Two
        // different imports can share a lease but require both comparisons.
        let mut numeric: HashSet<_> = proof.numeric.iter().map(|p| p.lease.as_ptr()).collect();
        versions
            .numeric
            .retain(|pin| numeric.insert(pin.lease.as_ptr()));
        versions.extend(proof);
        let aliases = CodecAliases {
            ids: vec![None; identities.len()],
            ..Default::default()
        };
        Ok(Self {
            versions,
            identities,
            aliases: Mutex::new(aliases),
        })
    }

    pub(crate) fn check(&self, reg: &RegistryClient) -> Result<(), RegistryError> {
        self.check_with(|guid| lock(&reg.protected_inputs).watch_global(guid))
    }

    // Final certification already holds the publication lock.
    fn check_locked(&self, known: &mut ProtectedInputs) -> Result<(), RegistryError> {
        self.check_with(|guid| known.watch_global(guid))
    }

    fn check_with(
        &self,
        mut authority: impl FnMut(Uuid) -> Arc<GuidAuthority>,
    ) -> Result<(), RegistryError> {
        self.versions.check()?;
        let mut provisional = Vec::new();
        for (index, identity) in self.identities.iter().enumerate() {
            let (guid, only_owners) = identity.evidence.resolve()?;
            let Some(guid) = guid else {
                continue;
            };
            if only_owners {
                provisional.push((index, guid));
                continue;
            }
            // Bind an authoritative GUID once per generation. Live owner
            // claims still need to agree with it on every use.
            if identity.bound.get().is_none() {
                let mut aliases = lock(&self.aliases);
                let previous = *aliases.guids.entry(guid).or_insert(identity.local);
                if *aliases.ids[identity.local].get_or_insert(guid) != guid
                    || (previous != identity.local
                        && (previous == 0
                            || identity.local == 0
                            || !identity
                                .global
                                .same_writer(&self.identities[previous].global)))
                {
                    return Err(RegistryError::WriterConflict("schema GUID".into()));
                }
                let _ = identity.bound.set(guid);
            }
            // An explicit root GUID is certified immutably by confirm_writer
            // or confirm_codec. A late claim must be checked, not certified.
            if identity.local != 0 || identity.evidence.known.is_none() {
                identity.global.check(guid, &mut authority)?;
            }
        }
        self.check_provisional(&provisional, authority)
    }

    // Owner-only GUIDs are compared with what is bound for good and with
    // each other on every check, never remembered: retiring an owner must
    // restore the codec without any new observation.
    fn check_provisional(
        &self,
        provisional: &[(usize, Uuid)],
        mut authority: impl FnMut(Uuid) -> Arc<GuidAuthority>,
    ) -> Result<(), RegistryError> {
        if provisional.is_empty() {
            return Ok(());
        }
        let conflict = || RegistryError::WriterConflict("schema GUID".into());
        let aliases = lock(&self.aliases);
        for (position, &(index, guid)) in provisional.iter().enumerate() {
            let identity = &self.identities[index];
            if aliases.ids[identity.local].is_some_and(|bound| bound != guid) {
                return Err(conflict());
            }
            let clash = |other: usize| {
                other != identity.local
                    && (other == 0
                        || identity.local == 0
                        || !identity.global.same_writer(&self.identities[other].global))
            };
            if aliases.guids.get(&guid).is_some_and(|&other| clash(other)) {
                return Err(conflict());
            }
            for &(other_index, other_guid) in &provisional[..position] {
                let other = self.identities[other_index].local;
                if (other_guid == guid && clash(other))
                    || (other == identity.local && other_guid != guid)
                {
                    return Err(conflict());
                }
            }
            identity.global.check_unbound(guid, &mut authority)?;
        }
        Ok(())
    }
}

// A root-relative rewrite can be equivalent for the writer alone but
// change its meaning when retrieved under a parent URI. Preserve this
// distinction when a GET supersedes a POST, including on cache hits.
#[derive(Clone, Copy, PartialEq, Eq)]
enum JsonScope {
    Any,
    Portable,
    StandaloneOnly,
}

impl JsonScope {
    // A later lookup may submit the rooted spelling verbatim. It cannot
    // erase a relative contract submitted in an earlier registration.
    fn for_post(
        kind: SchemaType,
        standalone: bool,
        submitted: &str,
        returned: &str,
        prior: Option<&VersionObservation>,
    ) -> Self {
        if kind != SchemaType::Json {
            return Self::Any;
        }
        if !standalone {
            return Self::Portable;
        }
        if prior.is_some_and(|p| {
            p.scope == Self::StandaloneOnly
                || Self::from_spelling(kind, &p.schema, submitted) == Self::StandaloneOnly
        }) {
            return Self::StandaloneOnly;
        }
        Self::from_spelling(kind, submitted, returned)
    }

    // Only used alongside a writer equivalence check. Whitespace and
    // object key order are portable; an accepted $ref rewrite is not.
    fn from_spelling(kind: SchemaType, submitted: &str, stored: &str) -> Self {
        if kind == SchemaType::Json
            && submitted != stored
            && serde_json::from_str::<Value>(submitted).ok()
                != serde_json::from_str::<Value>(stored).ok()
        {
            Self::StandaloneOnly
        } else {
            Self::Any
        }
    }

    fn merge(self, next: Self) -> Option<Self> {
        match (self, next) {
            (Self::Portable, Self::StandaloneOnly) | (Self::StandaloneOnly, Self::Portable) => None,
            (Self::Any, scope) | (scope, _) => Some(scope),
        }
    }
}

// First publication is not a deletion: normalization may itself fetch the
// missing document and check it. Keep the deletion fence while expiring any
// plan that has not reconciled the newly discovered writer and its children.
#[derive(Default)]
struct Unobserved {
    dependency: Arc<()>,
    missing: Arc<()>,
}

// Hold just the shared document until the walk budgets its text and edges.
enum DependencyWriter {
    Get(Arc<SubjectVersionInfo>, usize),
    Post(Arc<VersionObservation>),
}

// A certified selector can supply the writer when the ID GET is denied.
// Borrow the document for comparison; don't promote it to a cached ID GET.
#[derive(Clone)]
enum NumericWriter {
    Id(Arc<Schema>),
    Selector(Arc<SubjectVersionInfo>),
    Certified(TypedWriter),
}

impl fmt::Debug for NumericWriter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NumericWriter").finish_non_exhaustive()
    }
}

impl NumericWriter {
    fn binding(&self) -> (SchemaType, &str, &[Reference]) {
        match self {
            Self::Id(s) => (s.schema_type, &s.schema, &s.references),
            Self::Selector(s) => (s.schema_type, &s.schema, &s.references),
            Self::Certified(typed) => typed.binding(),
        }
    }
}

impl ProtectedInputs {
    // Every accepted ID GET and certification, including a losing concurrent
    // reply, carries its spelling evidence to the known GUID. A GUID-less
    // reply cannot retract a previous disclosure or verification.
    fn publish_writer(
        &mut self,
        key: &LocalId,
        guid: Option<Uuid>,
        writer: Fingerprint,
        document: NumericWriter,
    ) -> &mut NumericAuthority {
        let guid = guid.or_else(|| self.cached_guid(key));
        let state = self.numeric.entry(key.clone()).or_default();
        let initial = state.writer.get_or_insert(writer);
        let docs = state.documents.get_or_insert_default();
        let binding = document.binding();
        if binding.0 == SchemaType::Json {
            let restricted = match docs.first.get() {
                Some(first) => {
                    *initial != writer
                        && JsonScope::from_spelling(binding.0, first.binding().1, binding.1)
                            == JsonScope::StandaloneOnly
                }
                None => docs.posts.restricts(&key.0, binding, &Default::default()),
            };
            if restricted {
                docs.standalone_only.store(true, Ordering::Release);
            }
            if let Some(guid) = guid.or(state.verified) {
                self.global.entry(guid).or_default().observe_numeric(
                    &key.0,
                    binding,
                    docs.standalone_only.load(Ordering::Acquire),
                );
            }
        }
        docs.first.get_or_init(|| document);
        state
    }

    // The retained typed file writer of a registration, as a spelling to
    // compare against when no numeric document is readable. Unlike
    // `numeric_writer` it is not independent evidence, so a contradiction
    // with it expires the numeric proof instead of disputing the ID.
    fn comparison_writer(&self, key: &LocalId) -> Option<NumericWriter> {
        self.numeric_writer(key).or_else(|| {
            self.numeric
                .get(key)?
                .typed
                .clone()
                .map(NumericWriter::Certified)
        })
    }

    fn numeric_writer(&self, key: &LocalId) -> Option<NumericWriter> {
        self.by_id
            .get(key)
            .cloned()
            .map(NumericWriter::Id)
            .or_else(|| {
                self.numeric
                    .get(key)?
                    .selector
                    .upgrade()
                    .map(NumericWriter::Selector)
            })
    }
}

struct DependencyEvidence {
    publication: VersionPin,
    id: i32,
    guid: Option<Uuid>,
    writer: DependencyWriter,
    numeric_alias: Option<NumericWriter>,
}

struct VersionIdentity {
    publication: u64,
    // Compatible updates (e.g. learning a GUID) retain the original token.
    slot: Arc<()>,
    // A standalone-equivalent JSON rewrite may still change an import.
    dependency: Arc<()>,
    // This version's claim to its GUID. A disputed command (which rotates
    // `slot`) leaves a cached GET's claim intact until deletion or disproof.
    claim: Arc<()>,
    missing_guid: Option<Arc<OnceLock<Uuid>>>,
    id: i32,
    scope: JsonScope,
    // Checked independently of the raw reply. A file selector can verify a
    // binding without a version GET, and a numbered reply can omit its GUID.
    guid: Option<Uuid>,
    cached: Option<CachedVersion>,
    // A verified POST establishes a writer but never satisfies a version GET.
    post: Option<Arc<VersionObservation>>,
}

#[derive(Clone, PartialEq, Eq)]
struct VersionObservation {
    id: i32,
    guid: Option<Uuid>,
    schema_type: SchemaType,
    schema: Arc<str>,
    references: Arc<[Reference]>,
    // Only a disclosed document, not a fallback from the submission,
    // may identify an active numeric writer to other registry consumers.
    writer: Option<Fingerprint>,
    submitted: bool,
    scope: JsonScope,
}

// In-flight plans must revisit an omitted GUID on publication. Retained
// codecs instead need its value, without re-locking each version per record.
#[derive(Default)]
struct GuidWatch {
    lease: Arc<()>,
    value: Arc<OnceLock<Uuid>>,
}

impl VersionIdentity {
    fn dependency_writer(&self) -> DependencyWriter {
        match &self.cached {
            Some(cached) => DependencyWriter::Get(cached.info.clone(), cached.response_bytes),
            None => DependencyWriter::Post(self.post.clone().expect("a verified GET or POST")),
        }
    }

    fn writer(&self) -> Option<Fingerprint> {
        self.cached
            .as_ref()
            .map(|cached| cached.writer)
            .or_else(|| self.post.as_ref()?.writer)
    }

    fn observe_guid(&self, attached: &Weak<()>, context: &str, inputs: &Mutex<ProtectedInputs>) {
        if let Some(guid) = self.guid {
            let document = match &self.cached {
                Some(get) => OwnerDocument::Get(Arc::downgrade(&get.info)),
                None => OwnerDocument::Post(Arc::downgrade(
                    self.post.as_ref().expect("a verified GET or POST"),
                )),
            };
            lock(inputs)
                .numeric
                .entry((context.to_owned(), self.id))
                .or_default()
                .version_guids
                .get_or_insert_default()
                .publish(GuidOwner {
                    document,
                    guid,
                    attached: attached.clone(),
                    claim: Arc::downgrade(&self.claim),
                });
        }
    }

    fn guid_cell(&mut self) -> Arc<OnceLock<Uuid>> {
        match self.guid {
            Some(guid) => Arc::new(OnceLock::from(guid)),
            None => self.missing_guid.get_or_insert_default().clone(),
        }
    }

    fn evidence(
        &mut self,
        known: &mut ProtectedInputs,
        context: &str,
    ) -> Result<(GuidEvidence, NumericPin), RegistryError> {
        let mut evidence = GuidEvidence {
            version: Some(self.guid_cell()),
            ..Default::default()
        };
        let pin = known.watch_guid((context.to_owned(), self.id), &mut evidence)?;
        Ok((evidence, pin))
    }

    fn learn_guid(&mut self, guid: Option<Uuid>) {
        if let Some(guid) = guid {
            self.guid = Some(guid);
            if let Some(missing) = self.missing_guid.take() {
                let _ = missing.set(guid);
            }
        }
    }

    // Keep the writer and its protection, but never let a GUID-less refresh
    // or a numbered cache hit assert the disproved GUID again. The command
    // and dependency leases have independent lifetimes.
    fn withdraw_guid(&mut self) {
        self.claim = Arc::new(());
        self.guid = None;
        if let Some(cached) = &mut self.cached
            && cached.info.guid.is_some()
        {
            Arc::make_mut(&mut cached.info).guid = None;
        }
        if let Some(post) = &mut self.post {
            Arc::make_mut(post).guid = None;
        }
    }

    fn token(&self, dependency: bool) -> Weak<()> {
        Arc::downgrade(if dependency {
            &self.dependency
        } else {
            &self.slot
        })
    }

    // A conflicting POST can retire the command while leaving a cached GET
    // in place. Capture both tokens under the same version lock.
    fn tokens(&self, dependency: bool) -> (Weak<()>, Weak<()>) {
        (self.token(dependency), Arc::downgrade(&self.claim))
    }

    fn set_scope(&mut self, scope: JsonScope) {
        if scope == JsonScope::StandaloneOnly && self.scope != scope {
            self.dependency = Arc::new(());
        }
        self.scope = scope;
    }

    fn merge_scope(&mut self, next: JsonScope) -> Option<()> {
        self.set_scope(self.scope.merge(next)?);
        Some(())
    }

    fn observed(&self) -> VersionObservation {
        if let Some(cached) = &self.cached {
            let info = &cached.info;
            VersionObservation {
                id: self.id,
                guid: self.guid,
                schema_type: info.schema_type,
                schema: Arc::from(info.schema.as_str()),
                references: Arc::from(info.references.as_slice()),
                writer: Some(cached.writer),
                submitted: false,
                scope: self.scope,
            }
        } else {
            let mut observed = self
                .post
                .as_deref()
                .expect("a verified GET or POST")
                .clone();
            observed.guid = self.guid;
            observed.scope = self.scope;
            observed
        }
    }

    fn check_usage(
        &self,
        dependency: bool,
        subject: &Subject,
        version: i32,
    ) -> Result<(), RegistryError> {
        if dependency && self.scope == JsonScope::StandaloneOnly {
            return Err(RegistryError::WriterConflict(format!(
                "{subject}@{version}"
            )));
        }
        Ok(())
    }

    fn agrees(&self, id: i32, guid: Option<Uuid>) -> bool {
        self.id == id && !matches!((self.guid, guid), (Some(a), Some(b)) if a != b)
    }
}

// Revalidate the generation captured before preflight and its dependency
// proof immediately before every POST, including after backoff and OAuth.
struct WriterPost<'a> {
    plan: &'a WriterChecks<'a>,
    binding: &'a VersionBinding<'a>,
    number: Option<i32>,
    registration: Option<(&'a NewSchema, Arc<mutation::PendingNumeric>)>,
}

/// Hold the same subject generation across the version, ID and GUID reads.
pub(crate) struct VersionBinding<'a> {
    pub(crate) subject: &'a Subject,
    request: VersionRequest,
    // Only a compatibility check against latest follows the moving head.
    latest: bool,
    pending: Option<Weak<()>>,
    url: String,
}

impl VersionBinding<'_> {
    fn watch(&mut self, requested: Option<Version>) {
        let mut versions = lock(&self.request.versions);
        self.request.head_revision = versions.head_revision;
        self.request.publication = versions.publication;
        self.request.owner_revision = self.request.owners.revision.load(Ordering::Acquire);
        match requested {
            Some(Version::Latest) => self.latest = true,
            Some(Version::Number(n)) => self.pending = versions.watch(n),
            None => {
                // Recovery must keep narrowing the original registration.
                self.request
                    .unknown
                    .get_or_insert_with(|| versions.watch_unknown(false, None));
            }
        }
    }

    fn check(&self, version: Option<i32>) -> Result<(), RegistryError> {
        self.check_locked(&lock(&self.request.versions), version)
    }

    fn check_locked(
        &self,
        versions: &VersionStore,
        version: Option<i32>,
    ) -> Result<(), RegistryError> {
        if self.request.attached.strong_count() == 0 {
            return Err(RegistryError::WriterConflict(self.subject.qualified()));
        }
        match version {
            Some(n) if !self.request.current(versions, n) => Err(RegistryError::WriterConflict(
                format!("{}@{n}", self.subject),
            )),
            // Until the server identifies the version, any removal or dispute
            // could affect it. A new registration can also change latest.
            None if self.request.changed_without_number(versions)
                || (self.latest && self.request.head_revision != versions.head_revision) =>
            {
                let mut target = self.subject.qualified();
                if self.latest {
                    target.push_str("@latest");
                }
                Err(RegistryError::WriterConflict(target))
            }
            _ => Ok(()),
        }
    }

    fn observe_miss(
        &mut self,
        error: &RegistryError,
        requested: Option<Version>,
    ) -> Result<(), RegistryError> {
        let mut versions = lock(&self.request.versions);
        let number = match requested {
            Some(Version::Number(n)) => Some(n),
            _ => None,
        };
        self.check_locked(&versions, number)?;
        if (error.is_subject_not_found() || (requested.is_none() && error.is_schema_not_found()))
            && (self.request.head_revision != versions.head_revision
                || self.request.publication != versions.publication)
        {
            return Err(RegistryError::WriterConflict(self.subject.qualified()));
        }
        // The failure is not itself a concurrent cold reader.
        self.pending = None;
        self.request.record_miss(&mut versions, error, requested);
        Ok(())
    }

    // The registry has contradicted this pin only as an import. Expire
    // prepared parents, not standalone readers, even if the POST is rejected.
    fn restrict_to_root(&self, version: i32) {
        let mut versions = lock(&self.request.versions);
        if self.request.current(&versions, version)
            && let Some(identity) = versions.entries.get_mut(&version)
        {
            identity.set_scope(JsonScope::StandaloneOnly);
        }
    }

    fn pin(&self, number: impl Into<Option<i32>>, slot: Weak<()>) -> VersionPin {
        let number = number.into();
        VersionPin {
            attached: self.request.attached.clone(),
            slot,
            claim: Weak::new(),
            unknown: None,
            versions: Arc::downgrade(&self.request.versions),
            context: Arc::from(self.subject.context.as_str()),
            number,
            url: number.map_or_else(|| self.url.clone(), |n| format!("{}/{n}", self.url)),
        }
    }

    fn numbered_pin(&self, number: i32, (slot, claim): (Weak<()>, Weak<()>)) -> VersionPin {
        VersionPin {
            claim,
            ..self.pin(number, slot)
        }
    }

    // Before dispatch, distinguish absences already on the wire from later
    // ones. Keep both fences until we know if the registry names a version.
    fn begin_registration(&mut self) -> Result<VersionPin, RegistryError> {
        let mut versions = lock(&self.request.versions);
        self.check_locked(&versions, None)?;
        versions.publication += 1;
        self.request.publication = versions.publication;
        let lease = Arc::new(());
        let mut pin = self.pin(None, Arc::downgrade(&lease));
        pin.unknown = Some(versions.watch_unknown(false, Some(lease)));
        self.request.unversioned = Some(pin.slot.clone());
        self.request.unknown.clone_from(&pin.unknown);
        Ok(pin)
    }

    fn dependency_pin(&self, version: i32) -> Result<VersionPin, RegistryError> {
        self.dependency_snapshot(version).map(|(pin, _)| pin)
    }

    // Bind the import walk to the document that owns this dependency token.
    fn dependency_snapshot(
        &self,
        version: i32,
    ) -> Result<(VersionPin, DependencyWriter), RegistryError> {
        let versions = lock(&self.request.versions);
        let identity = versions
            .entries
            .get(&version)
            .filter(|_| self.request.current(&versions, version))
            .ok_or_else(|| RegistryError::WriterConflict(format!("{}@{version}", self.subject)))?;
        identity.check_usage(true, self.subject, version)?;
        Ok((
            self.pin(version, identity.token(true)),
            identity.dependency_writer(),
        ))
    }

    // A prior GET can save the read-back, but cannot bypass its size limit.
    fn needs_readback(&self, version: i32) -> Result<bool, RegistryError> {
        let versions = lock(&self.request.versions);
        self.check_locked(&versions, Some(version))?;
        let identity = versions
            .entries
            .get(&version)
            .ok_or_else(|| RegistryError::WriterConflict(format!("{}@{version}", self.subject)))?;
        identity.check_usage(true, self.subject, version)?;
        if let Some(hit) = &identity.cached {
            ReferenceBudget::default().charge(0, hit.response_bytes)?;
            return Ok(false);
        }
        Ok(identity
            .post
            .as_ref()
            .expect("a verified GET or POST")
            .submitted)
    }

    // Snapshot the writer identity and both fences under the same lock.
    // The structural proof survives compatible enrichment; the second fence
    // is replaceable only after this plan has checked the new evidence.
    fn capture_dependency(
        &self,
        reg: &RegistryClient,
        version: i32,
        proof: &mut VersionProof,
        incomplete: &mut HashMap<(Subject, i32), DependencyWatch>,
    ) -> Result<Option<DependencyEvidence>, RegistryError> {
        let mut versions = lock(&self.request.versions);
        if !self.request.current(&versions, version) {
            return Err(RegistryError::WriterConflict(format!(
                "{}@{version}",
                self.subject
            )));
        }
        let key = (self.subject.clone(), version);
        if let Some(identity) = versions.entries.get_mut(&version) {
            identity.check_usage(true, self.subject, version)?;
            let publication = self.pin(version, identity.token(true));
            proof.dependencies.push(publication.clone());
            let context = &self.subject.context;
            let mut known = lock(&reg.protected_inputs);
            // Compare the actual spelling outside the cache locks. The first
            // digest can still be a file's even after the ID became readable.
            let numeric_alias = known.comparison_writer(&(context.clone(), identity.id));
            let (evidence, pin) = identity.evidence(&mut known, context)?;
            let checked = evidence.value()?;
            drop(known);
            proof.numeric.push(pin.clone());
            incomplete.insert(
                key,
                DependencyWatch::Writer {
                    evidence,
                    checked,
                    pending_writer: Some(pin),
                    // The plan attaches its typed writer with the pinned closure.
                    global: None,
                    url: publication.url.clone(),
                },
            );
            return Ok(Some(DependencyEvidence {
                publication,
                id: identity.id,
                guid: checked,
                writer: identity.dependency_writer(),
                numeric_alias,
            }));
        }
        let slot = versions.unobserved(version);
        proof
            .dependencies
            .push(self.pin(version, Arc::downgrade(&slot.dependency)));
        incomplete.insert(
            key,
            DependencyWatch::Cold(self.pin(version, Arc::downgrade(&slot.missing))),
        );
        Ok(None)
    }

    // Snapshot the document and its claim together. Even an unchanged
    // version slot can lose and renew a GUID while verification is pending.
    fn observed(
        &self,
        version: i32,
    ) -> Result<Option<(VersionObservation, Weak<()>)>, RegistryError> {
        let versions = lock(&self.request.versions);
        self.check_locked(&versions, Some(version))?;
        Ok(versions
            .entries
            .get(&version)
            .map(|entry| (entry.observed(), Arc::downgrade(&entry.claim))))
    }

    // Called after the submitted and returned writers (including normalized
    // spellings) have been checked. A concurrent change needs its own proof.
    fn publish_post(
        &self,
        reg: &RegistryClient,
        version: i32,
        previous: Option<&VersionObservation>,
        observed: VersionObservation,
        proof: &mut VersionProof,
    ) -> Result<Arc<OnceLock<Uuid>>, RegistryError> {
        let conflict = || RegistryError::WriterConflict(format!("{}@{version}", self.subject));
        let mut versions = lock(&self.request.versions);
        if !self.request.current(&versions, version) {
            return Err(conflict());
        }
        versions.observe_active_version(version);
        if let Some(identity) = versions.entries.get_mut(&version) {
            let current = identity.observed();
            if !identity.agrees(observed.id, observed.guid)
                || (previous != Some(&current)
                    && (observed.schema_type != current.schema_type
                        || observed.schema != current.schema
                        || !same_bindings(
                            &self.subject.context,
                            &observed.references,
                            &current.references,
                        )))
                || identity.merge_scope(observed.scope).is_none()
            {
                versions.invalidate(version, VersionChange::ConflictingPost);
                return Err(conflict());
            }
            identity.learn_guid(observed.guid);
            // A partial reply can add a GUID without superseding an
            // already disclosed writer with the submitted spelling.
            if identity.cached.is_none()
                && !observed.submitted
                && (observed.writer.is_some() || identity.writer().is_none())
            {
                identity.post = Some(Arc::new(observed));
            }
        } else {
            if previous.is_some() {
                return Err(conflict());
            }
            let dependency = versions
                .unobserved
                .remove(&version)
                .filter(|_| observed.scope != JsonScope::StandaloneOnly)
                .map(|pending| pending.dependency)
                .unwrap_or_default();
            versions.entries.insert(
                version,
                VersionIdentity {
                    publication: 0,
                    slot: Arc::new(()),
                    dependency,
                    claim: Arc::new(()),
                    missing_guid: None,
                    id: observed.id,
                    scope: observed.scope,
                    guid: observed.guid,
                    cached: None,
                    post: Some(Arc::new(observed)),
                },
            );
        }
        versions.published(version);
        let identity = versions
            .entries
            .get_mut(&version)
            .expect("published version");
        proof.root = Some(self.numbered_pin(version, identity.tokens(false)));
        identity.observe_guid(
            &self.request.attached,
            &self.subject.context,
            &reg.protected_inputs,
        );
        Ok(identity.guid_cell())
    }
}

// A normalized dependency needs its own children to compare both spellings.
// Defer that check to the walk's postorder rather than opening a second walk.
// A later GET can contradict either a verified POST or a cached GET.
// Keep the numeric generation that was current before resolving imports.
#[derive(Clone)]
struct GetComparison {
    prior: VersionObservation,
    cached: bool,
    revision: u64,
}

type PendingVersions = HashMap<VersionKey, (GetComparison, VersionRequest, usize)>;

enum VersionRead<'a> {
    Browse {
        deleted: bool,
    },
    // Read back a numbered JSON registration under the dependency budget,
    // comparing the disclosure as a standalone writer before checking scope.
    Stored(&'a mut ReferenceBudget),
    Dependency(
        &'a mut ReferenceBudget,
        &'a mut PendingVersions,
        &'a mut VersionProof,
    ),
    Writer(&'a mut VersionProof),
}

/// Schema Registry client. Cheap to share via `Arc`.
pub struct RegistryClient {
    http: reqwest::Client,
    bases: Vec<Url>,
    auth: RegistryAuth,
    token: tokio::sync::Mutex<Option<CachedToken>>,
    retries: u32,
    timeout: Duration,
    deadline: Duration,
    on_retry: Option<RetryNotice>,
    context: String,
    // Prepared files are bound to the client that read their dependencies.
    identity: Arc<()>,
    // Encoder selectors (including cached replay schemas) share a client.
    // Never forget protection found on a later key/value lookup.
    protected_inputs: Arc<Mutex<ProtectedInputs>>,
    // A write can change owners without changing a writer. An ID or even the
    // deleted version may be unknown, but the affected context is always known.
    subjects_revision: Mutex<HashMap<String, Arc<owners::OwnerLists>>>,
    versions: Arc<Mutex<HashMap<String, SubjectGeneration>>>,
    delete_gates: mutation::DeleteGates,
    /// Signalled when an abandoned mutation's task ends.
    #[cfg(test)]
    detached_exit: Arc<tokio::sync::Notify>,
}

type LocalId = (String, i32);

/// The numeric cache revision observed *before* a GET or cache hit. Keep it
/// through any global lookup so a conflict invalidates all pending readers.
#[derive(Clone, Debug)]
pub(crate) struct NumericRead {
    pub(crate) context: String,
    pub(crate) id: i32,
    revision: u64,
    // Only fallbacks depend on absence in another context. An explicit
    // default-context lookup of the same ID has no such dependency.
    preferred: Option<(LocalId, MissRevision)>,
}

// A registration with no reliable ID can affect any prior miss in its
// context. Mask those reads if the submission was protected, without
// attaching that protection to unrelated IDs or future lookups.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct MissRevision {
    changes: u64,
    // Keep a format for masking even when no default reply was available.
    protected: Option<(u64, SchemaType)>,
}

impl NumericRead {
    fn key(&self) -> LocalId {
        (self.context.clone(), self.id)
    }

    pub(crate) fn subject_key(&self) -> (String, i32, u64) {
        (self.context.clone(), self.id, self.revision)
    }

    fn superseded(&self, known: &ProtectedInputs) -> bool {
        self.preferred
            .as_ref()
            .is_some_and(|(key, prior)| known.miss_revision(key) != *prior)
    }

    fn uncertain_protection(&self, known: &ProtectedInputs) -> Option<SchemaType> {
        let (key, prior) = self.preferred.as_ref()?;
        let current = known.uncertain_registrations.get(&key.0)?.protected?;
        (Some(current) != prior.protected).then_some(current.1)
    }
}

#[derive(Default)]
struct NumericAuthority {
    revision: u64,
    // Positive ID, owner, version or registration replies retire prior
    // misses, even without any new evidence about the writer itself.
    observations: u64,
    // Separate from the masking links retained even for failed selectors.
    verified: Option<Uuid>,
    // A numeric GET can independently supply a previously absent GUID.
    // Keep observers on exactly this revision, even after enrichment.
    watched_guid: Option<GuidWatch>,
    // A matching active version can supply a GUID to a root or import
    // without treating the claim as a verified numeric/global alias.
    version_guids: Option<Arc<VersionGuids>>,
    // The first GET or verified selector, even if the ID endpoint is denied.
    writer: Option<Fingerprint>,
    documents: Option<Arc<NumericDocuments>>,
    typed: Option<TypedWriter>,
    // Borrow the certified spelling for registration comparisons when the
    // numeric endpoint was denied. Never keep a discarded document alive.
    selector: Weak<SubjectVersionInfo>,
    disputed: bool,
}

impl NumericAuthority {
    fn watch(&mut self, cached: Option<Uuid>) -> &GuidWatch {
        let watch = self.watched_guid.get_or_insert_default();
        if let Some(guid) = cached.or(self.verified) {
            let _ = watch.value.set(guid);
        }
        watch
    }

    fn standalone_only(&self) -> bool {
        self.documents
            .as_ref()
            .is_some_and(|docs| docs.standalone_only.load(Ordering::Acquire))
    }

    fn publish_guid(&self, guid: Uuid) {
        if let Some(watch) = &self.watched_guid {
            let _ = watch.value.set(guid);
        }
    }
}

/// Shared by selectors and decoders. A rule or metadata omitted in one reply
/// can be supplied by another; two different explicit values are not safe to
/// reconcile into a field mask. Never expose this as schema metadata.
#[derive(Clone, Default)]
struct Protection {
    enabled: bool,
    conflict: bool,
    format: Option<SchemaType>,
    // A concrete owner is needed to interpret an as-yet unverified global
    // response. Once verified, the global binding is independent of the caller.
    writer: Option<Fingerprint>,
    owner: Option<Arc<str>>,
    rules: Option<Arc<Value>>,
    metadata: Option<Arc<Value>>,
}

impl Protection {
    fn observed(
        context: Option<&str>,
        format: SchemaType,
        schema: &str,
        references: &[Reference],
        rules: Option<&Value>,
        metadata: Option<&Value>,
    ) -> Self {
        // Inline tags can change even when rules and metadata do not. Use
        // exact schema text, but compare bindings by their qualified targets.
        // A global GET has no owner; guid_protection checks it when one is known.
        let writer = context.map(|ctx| Fingerprint::new(ctx, format, schema, references));
        Self::for_writer(context, format, writer.as_ref(), rules, metadata)
    }

    fn for_writer(
        context: Option<&str>,
        format: SchemaType,
        writer: Option<&Result<Fingerprint, RegistryError>>,
        rules: Option<&Value>,
        metadata: Option<&Value>,
    ) -> Self {
        let enabled = Contract::enabled(rules);
        Self {
            enabled,
            conflict: matches!(writer, Some(Err(_))),
            format: Some(format),
            writer: writer.and_then(|r| r.as_ref().ok()).copied(),
            owner: context.map(Arc::from),
            rules: rules.filter(|_| enabled).cloned().map(Arc::new),
            metadata: metadata.cloned().map(Arc::new),
        }
    }

    fn submitted(context: &str, schema: &NewSchema) -> Self {
        Self::observed(
            Some(context),
            schema.schema_type,
            &schema.schema,
            &schema.references,
            schema.rule_set.as_ref(),
            schema.metadata.as_ref(),
        )
    }

    fn merge(&mut self, other: &Self) {
        self.enabled |= other.enabled;
        self.conflict |= other.conflict;
        self.format = self.format.or(other.format);
        fn differs<T: Clone + Eq>(prior: &mut Option<T>, next: &Option<T>) -> bool {
            next.as_ref()
                .is_some_and(|value| prior.get_or_insert_with(|| value.clone()) != value)
        }
        self.conflict |= differs(&mut self.writer, &other.writer);
        if self.owner.is_none() {
            self.owner.clone_from(&other.owner);
        }
        self.conflict |= differs(&mut self.rules, &other.rules);
        self.conflict |= differs(&mut self.metadata, &other.metadata);
    }
}

type VersionKey = (String, i32);

// A binding can be contradicted by a new ID at the same subject/version,
// even if neither ID ever receives a contradictory schema of its own.
struct PinnedWriter {
    local: LocalId,
    guid: Option<Uuid>,
    writer: Option<Fingerprint>,
    conflict: bool,
}

/// The resolver returns the complete, budgeted transitive closure. Store just
/// its version keys: the client retains the original fingerprints even when a
/// version cache entry is evicted or a subsequent lookup is rejected.
#[derive(Debug, Default)]
pub(crate) struct MaskDependencies {
    pins: Vec<VersionKey>,
    // These are always read and written under the client's protection lock.
    checked: AtomicU64,
    agreed: AtomicBool,
}

impl MaskDependencies {
    pub(crate) fn new(refs: &[ResolvedReference]) -> Self {
        Self {
            pins: refs
                .iter()
                .map(|r| (r.info.subject.clone(), r.info.version))
                .collect(),
            ..Default::default()
        }
    }
}

#[derive(Default)]
struct ProtectedInputs {
    // A numeric reply can disprove a claim. Publish its GUID and invalidate
    // cached mask checks together, under the same lock as the other evidence.
    by_id: HashMap<LocalId, Arc<Schema>>,
    numeric: HashMap<LocalId, NumericAuthority>,
    global: HashMap<Uuid, Arc<GuidAuthority>>,
    ids: HashMap<LocalId, Protection>,
    guids: HashMap<Uuid, Protection>,
    // Only the writer verifier can establish an alias. A version, registration
    // or ID read can also justify masking a GUID without certifying a link.
    aliases: HashMap<LocalId, Uuid>,
    claims: HashMap<Uuid, HashSet<LocalId>>,
    claimed_guids: HashMap<LocalId, HashSet<Uuid>>,
    pins: HashMap<VersionKey, PinnedWriter>,
    generation: u64,
    // Evidence that resolving this client's local ID reached default context.
    fallback: HashSet<i32>,
    uncertain_registrations: HashMap<String, MissRevision>,
}

impl ProtectedInputs {
    fn observe_pin(
        &mut self,
        version: VersionKey,
        local: &LocalId,
        guid: Option<Uuid>,
        evidence: &Protection,
    ) {
        let pin = self.pins.entry(version).or_insert_with(|| PinnedWriter {
            local: local.clone(),
            guid,
            writer: evidence.writer,
            conflict: false,
        });
        pin.conflict |= pin.local != *local
            || pin.writer != evidence.writer
            || matches!((pin.guid, guid), (Some(a), Some(b)) if a != b);
        pin.guid = pin.guid.or(guid);
    }

    fn observe_id(&mut self, key: LocalId) {
        let state = self.numeric.entry(key).or_default();
        state.observations = state.observations.wrapping_add(1);
    }

    fn observe_local(
        &mut self,
        context: &str,
        id: i32,
        guid: Option<&str>,
        version: Option<VersionKey>,
        evidence: Protection,
    ) {
        let key = (context.to_owned(), id);
        if context != DEFAULT_CONTEXT {
            self.observe_id(key.clone());
        }
        let guid = guid.and_then(|s| Uuid::parse_str(s).ok());
        if let Some(version) = version {
            self.observe_pin(version, &key, guid, &evidence);
        }
        self.record(Some(key.clone()), None, evidence);
        // An ID-only registration or metadata-only version can supply the
        // rest of the evidence later. Keep the claim even before any rule.
        if !self.aliases.contains_key(&key)
            && let Some(g) = guid
        {
            self.claimed_guids.entry(key.clone()).or_default().insert(g);
            self.claims.entry(g).or_default().insert(key);
        }
    }

    fn record(
        &mut self,
        id: Option<LocalId>,
        guid: Option<Uuid>,
        mut evidence: Protection,
    ) -> bool {
        // Invalidate all successful dependency checks, including when a new
        // claim links two previously independent observations.
        self.generation = self.generation.wrapping_add(1);
        if let (Some(key), Some(g)) = (&id, guid) {
            self.aliases.entry(key.clone()).or_insert(g);
        }
        let linked = id.as_ref().and_then(|k| self.aliases.get(k)).copied();
        if matches!((linked, guid), (Some(a), Some(b)) if a != b) {
            // Two accepted GUIDs for one local ID: mask all three identities.
            evidence.enabled = true;
            evidence.conflict = true;
        }
        if let Some(old) = id.as_ref().and_then(|k| self.ids.get(k)) {
            evidence.merge(old);
        }
        for g in guid.into_iter().chain(linked) {
            if let Some(old) = self.guids.get(&g) {
                evidence.merge(old);
            }
        }
        if evidence.enabled || evidence.format.is_some() || evidence.conflict {
            if let Some(key) = id {
                self.ids.insert(key, evidence.clone());
            }
            for g in guid.into_iter().chain(linked) {
                self.guids.insert(g, evidence.clone());
            }
        }
        evidence.enabled
    }
}

impl fmt::Debug for RegistryClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryClient")
            .field("url", &self.url())
            .field("auth", &self.auth)
            .finish_non_exhaustive()
    }
}

impl RegistryClient {
    pub fn new(config: RegistryConfig) -> Result<Self, RegistryError> {
        let context = parse_context(&config.context).map_err(RegistryError::Config)?;
        if config.urls.is_empty() {
            return Err(RegistryError::Config(
                "no schema registry URL; set schema-registry-url for the cluster or pass --schema-registry URL".into(),
            ));
        }
        let mut bases = Vec::new();
        for u in &config.urls {
            let mut url = Url::parse(u).map_err(|e| {
                RegistryError::Config(format!(
                    "invalid schema registry URL {:?}: {e}",
                    redact_url_text(u)
                ))
            })?;
            if !matches!(url.scheme(), "http" | "https") {
                return Err(RegistryError::Config(format!(
                    "schema registry URL {:?} must start with http:// or https://",
                    redact_url_text(u)
                )));
            }
            if url.cannot_be_a_base() {
                return Err(RegistryError::Config(format!(
                    "invalid schema registry URL {:?}",
                    redact_url_text(u)
                )));
            }
            // Path segments are appended; drop a trailing slash so "x/" + "subjects" works.
            if url.path().ends_with('/') {
                let trimmed = url.path().trim_end_matches('/').to_string();
                url.set_path(&trimmed);
            }
            bases.push(url);
        }

        let mut builder = reqwest::Client::builder()
            // A redirect or protocol retry must not replay a write outside
            // our per-attempt proof check, deadline and target's delete gate.
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(config.timeout)
            .connect_timeout(config.timeout.min(Duration::from_secs(10)))
            .user_agent(concat!("kaf/", env!("CARGO_PKG_VERSION")));
        let read = |p: &PathBuf| {
            std::fs::read(p)
                .map_err(|e| RegistryError::Config(format!("cannot read {}: {e}", p.display())))
        };
        if let Some(pem) = &config.tls.ca_pem {
            let certs = reqwest::Certificate::from_pem_bundle(pem)
                .map_err(|e| RegistryError::Config(format!("invalid CA certificate: {e}")))?;
            for c in certs {
                builder = builder.add_root_certificate(c);
            }
        }
        if let Some(ca) = &config.tls.ca_file {
            let certs = reqwest::Certificate::from_pem_bundle(&read(ca)?).map_err(|e| {
                RegistryError::Config(format!("invalid CA file {}: {e}", ca.display()))
            })?;
            for c in certs {
                builder = builder.add_root_certificate(c);
            }
        }
        match (&config.tls.cert_file, &config.tls.key_file) {
            (Some(cert), Some(key)) => {
                let mut pem = read(cert)?;
                pem.push(b'\n');
                pem.extend(read(key)?);
                let id = reqwest::Identity::from_pem(&pem).map_err(|e| {
                    RegistryError::Config(format!(
                        "invalid client certificate {} / key {}: {e}",
                        cert.display(),
                        key.display()
                    ))
                })?;
                builder = builder.identity(id);
            }
            (None, None) => {}
            _ => {
                return Err(RegistryError::Config(
                    "TLS client authentication needs both clientfile and clientkeyfile".into(),
                ));
            }
        }
        if config.tls.insecure {
            builder = builder.danger_accept_invalid_certs(true);
        }
        if let Some(p) = &config.proxy {
            // SOCKS5 credentials travel in the URL's userinfo.
            let userinfo = p
                .credentials
                .as_ref()
                .map(|(u, pw)| format!("{}:{}@", percent_encode(u), percent_encode(pw)))
                .unwrap_or_default();
            let proxy = reqwest::Proxy::all(format!("socks5h://{userinfo}{}", p.address))
                .map_err(|e| RegistryError::Config(format!("invalid proxy {}: {e}", p.address)))?;
            builder = builder.proxy(proxy);
        }
        let http = builder
            .build()
            .map_err(|e| RegistryError::Config(request_chain(e)))?;
        Ok(Self {
            http,
            bases,
            auth: config.auth,
            token: tokio::sync::Mutex::new(None),
            retries: config.retries,
            timeout: config.timeout,
            deadline: config.deadline,
            on_retry: config.on_retry,
            context,
            identity: Arc::new(()),
            protected_inputs: Arc::default(),
            subjects_revision: Mutex::default(),
            versions: Arc::default(),
            delete_gates: Arc::default(),
            #[cfg(test)]
            detached_exit: Arc::default(),
        })
    }

    pub(crate) fn subjects_revision(&self, context: &str) -> u64 {
        lock(&self.subjects_revision)
            .get(context)
            .map_or(0, |lists| lists.revision.load(Ordering::Acquire))
    }

    fn subjects_revision_handle(&self, context: &str) -> Arc<AtomicU64> {
        self.owner_lists(context).revision.clone()
    }

    fn owner_lists(&self, context: &str) -> Arc<owners::OwnerLists> {
        lock(&self.subjects_revision)
            .entry(context.to_owned())
            .or_default()
            .clone()
    }

    fn notify(&self, msg: &str) {
        if let Some(n) = &self.on_retry {
            (n.0)(msg);
        }
    }

    /// The (first) base URL, without credentials.
    pub fn url(&self) -> String {
        redact(&self.bases[0])
    }

    /// Context used first for schema ID lookups.
    pub fn context(&self) -> &str {
        &self.context
    }

    pub(crate) fn protect_input(
        &self,
        context: &str,
        id: Option<i32>,
        guid: Option<Uuid>,
        enabled: bool,
    ) -> bool {
        self.protect(context, id, guid, enabled, None)
    }

    pub(crate) fn protect(
        &self,
        context: &str,
        id: Option<i32>,
        guid: Option<Uuid>,
        enabled: bool,
        format: Option<SchemaType>,
    ) -> bool {
        let mut known = lock(&self.protected_inputs);
        let local = id.map(|n| (context.to_owned(), n));
        let protected = known.record(
            local.clone(),
            guid,
            Protection {
                enabled,
                format,
                ..Default::default()
            },
        );
        protected
            || match local {
                Some(key) => known.local_protection(&key).enabled,
                None => guid.is_some_and(|g| known.guid_protection(g).enabled),
            }
    }

    pub(crate) fn reject_writer(
        &self,
        read: &NumericRead,
        dispute_numeric: bool,
        rejected_owner: Option<&VersionProof>,
    ) {
        // As in confirm_writer, lock the slot before its numeric owner list.
        let root = rejected_owner.and_then(|proof| proof.root.as_ref());
        let slots = root.and_then(|pin| pin.versions.upgrade());
        let mut versions = slots.as_deref().map(lock);
        let mut known = lock(&self.protected_inputs);
        let key = read.key();
        // A late failure cannot evict a corrected retry. A selector whose
        // writer or GUID was disproved must not veto an independent ID read;
        // withdraw only that slot's claim, not its protection or its peers.
        if known.revision(&key) == read.revision {
            if let Some(owner) = root.and_then(|pin| pin.owner(versions.as_deref_mut()?)) {
                known.withdraw_version_claim(&key, owner);
            }
            if dispute_numeric && known.by_id.contains_key(&key) {
                known.invalidate_numeric(&key);
            }
        }
        known.record(
            Some(key),
            None,
            Protection {
                conflict: true,
                ..Default::default()
            },
        );
    }
}

impl ProtectedInputs {
    fn revision(&self, key: &LocalId) -> u64 {
        self.numeric.get(key).map_or(0, |state| state.revision)
    }

    fn uncertain_registration(&mut self, context: &str, schema: &NewSchema) {
        let revision = self
            .uncertain_registrations
            .entry(context.into())
            .or_default();
        revision.changes = revision.changes.wrapping_add(1);
        if Contract::enabled(schema.rule_set.as_ref()) {
            revision.protected = Some((revision.changes, schema.schema_type));
        }
    }

    fn miss_revision(&self, key: &LocalId) -> MissRevision {
        let mut revision = self
            .uncertain_registrations
            .get(&key.0)
            .copied()
            .unwrap_or_default();
        if let Some(state) = self.numeric.get(key) {
            revision.changes = revision.changes.wrapping_add(state.observations);
        }
        revision
    }

    // Never let an old comparison evict a writer read after a correction.
    fn dispute_numeric(&mut self, key: &LocalId, revision: u64) {
        if self.revision(key) == revision {
            if self.numeric_writer(key).is_some() {
                self.invalidate_numeric(key);
            } else {
                // A file-only proof is not an independent ID document. A
                // corrected selector can still certify a denied ID endpoint.
                self.expire_numeric(key);
            }
        }
    }

    fn invalidate_numeric(&mut self, key: &LocalId) {
        self.expire_numeric(key).disputed = true;
    }

    /// Withdraws one numbered slot's GUID claim for an ID, keeping every other
    /// owner of that ID and all protection.
    fn withdraw_version_claim(&self, key: &LocalId, owner: &mut VersionIdentity) {
        if owner.guid.is_none() {
            return;
        }
        if let Some(versions) = self
            .numeric
            .get(key)
            .and_then(|state| state.version_guids.as_ref())
        {
            versions.withdraw(&Arc::downgrade(&owner.claim));
        }
        owner.withdraw_guid();
    }

    // Unknown normalization requires fresh evidence, but unlike an actual
    // contradiction, a new certified selector may supply it without an ID GET.
    fn expire_numeric(&mut self, key: &LocalId) -> &mut NumericAuthority {
        self.by_id.remove(key);
        let state = self.numeric.entry(key.clone()).or_default();
        state.revision = state.revision.wrapping_add(1);
        state.verified = None;
        state.watched_guid = None;
        state.writer = None;
        state.documents = None;
        state.typed = None;
        state.selector = Weak::new();
        state
    }

    fn watch_guid(
        &mut self,
        key: LocalId,
        evidence: &mut GuidEvidence,
    ) -> Result<NumericPin, RegistryError> {
        let id = key.1;
        let cached = self.cached_guid(&key);
        let state = self.numeric.entry(key).or_default();
        // A root registration may still refresh its own numeric writer.
        // A pinned dependency will not get a separate alias verification.
        if state.disputed && evidence.version.is_some() {
            return Err(RegistryError::WriterConflict(format!("schema ID {id}")));
        }
        let watch = state.watch(cached);
        evidence.numeric = Some(watch.value.clone());
        Ok(NumericPin {
            id,
            lease: Arc::downgrade(&watch.lease),
            documents: state.documents.get_or_insert_default().clone(),
            import: None,
        })
    }

    fn watch_owners(
        &mut self,
        (context, id): (&str, i32),
        evidence: &mut GuidEvidence,
        writer: &TypedWriter,
    ) {
        let key = (context.to_owned(), id);
        let cached = self.cached_guid(&key);
        let state = self.numeric.entry(key).or_default();
        evidence.numeric = Some(state.watch(cached).value.clone());
        evidence.observed = Some(Arc::new(ObservedGuid::new(
            state.version_guids.get_or_insert_default().clone(),
            context.into(),
            writer.clone(),
        )));
    }

    fn cached_guid(&self, key: &LocalId) -> Option<Uuid> {
        self.by_id
            .get(key)
            .and_then(|s| s.guid.as_deref())
            .and_then(|g| Uuid::parse_str(g).ok())
    }

    // Conflicting numeric GETs are stronger evidence than a version claim.
    // Keep both GUIDs protected even after eviction or a corrected retry,
    // without certifying either of the disputed aliases.
    fn dispute_guids(&mut self, key: LocalId, a: Uuid, b: Uuid, format: SchemaType) {
        let mask = Protection {
            enabled: true,
            conflict: true,
            format: Some(format),
            ..Default::default()
        };
        self.record(Some(key), None, mask.clone());
        self.record(None, Some(a), mask.clone());
        self.record(None, Some(b), mask);
    }

    // Claims are for protection only. Merge them at read time, in either
    // direction, so a later numeric GET can still disprove a claimed GUID.
    fn local_protection(&self, key: &LocalId) -> Protection {
        if let Some(g) = self.aliases.get(key) {
            return self.guid_protection(*g);
        }
        let mut evidence = self.ids.get(key).cloned().unwrap_or_default();
        if let Some(claims) = self.claimed_guids.get(key) {
            let actual = self.cached_guid(key);
            for &g in claims {
                if actual.is_none_or(|a| a == g) {
                    evidence.merge(&self.guid_protection(g));
                }
            }
        }
        evidence
    }

    fn guid_protection(&self, g: Uuid) -> Protection {
        let mut evidence = self.guids.get(&g).cloned().unwrap_or_default();
        if let Some(claims) = self.claims.get(&g) {
            // A GUID-only GET cannot confirm an ID. Honor protection from an
            // accepted local reply unless a local ID lookup contradicts it.
            for key in claims {
                if self.aliases.contains_key(key) {
                    continue; // confirmed links are already merged by record()
                }
                if self.cached_guid(key).is_some_and(|alias| alias != g) {
                    continue;
                }
                if let Some(claim) = self.ids.get(key) {
                    evidence.merge(claim);
                }
            }
        }
        if let (Some(owner), Some(writer), Some(authority)) =
            (&evidence.owner, evidence.writer, self.global.get(&g))
        {
            evidence.conflict |= !authority.agrees(owner, writer);
        }
        evidence
    }

    fn dependencies_agree(
        &self,
        dependencies: &MaskDependencies,
        root_rules: Option<&Value>,
    ) -> bool {
        if dependencies.pins.is_empty() {
            return true;
        }
        if dependencies.checked.load(Ordering::Relaxed) == self.generation {
            return dependencies.agreed.load(Ordering::Relaxed);
        }
        let unhandled_tags = Contract::unhandled_dependency_tags(root_rules);
        let agreed = dependencies.pins.iter().all(|version| {
            let Some(pin) = self.pins.get(version).filter(|pin| !pin.conflict) else {
                return false;
            };
            // A disproved alias must not taint an unrelated frame, but a
            // dependency explicitly pinned to that GUID is now disputed.
            if let Some(g) = pin.guid
                && (self
                    .aliases
                    .get(&pin.local)
                    .is_some_and(|alias| *alias != g)
                    || self.cached_guid(&pin.local).is_some_and(|alias| alias != g))
            {
                return false;
            }
            // An undisputed GUID is included via the alias or the pin's claim.
            // No imported rules or metadata went into the parent's mask,
            // regardless of whether they appeared in the first or a later GET.
            let evidence = self.local_protection(&pin.local);
            !evidence.conflict
                && evidence.writer == pin.writer
                && !evidence.enabled
                && !evidence.metadata.as_deref().is_some_and(&unhandled_tags)
        });
        // Recheck the graph and its metadata only after a new observation,
        // even for streams whose imported tags require whole-side masking.
        dependencies.agreed.store(agreed, Ordering::Relaxed);
        dependencies
            .checked
            .store(self.generation, Ordering::Relaxed);
        agreed
    }
}

impl RegistryClient {
    /// Check a failed or cached decode against all protection learned since it
    /// was prepared. A selective contract can only use metadata it actually saw.
    pub(crate) fn protected_format(
        &self,
        context: Option<&str>,
        id: SchemaId,
        read: Option<&NumericRead>,
        selective: Option<(bool, &MaskDependencies)>,
    ) -> Option<(String, SchemaType)> {
        let known = lock(&self.protected_inputs);
        let ctx = context.unwrap_or(&self.context);
        let (ctx, evidence) = match id {
            SchemaId::Id(n) => {
                if let Some(read) = read
                    && let Some(format) = read.uncertain_protection(&known)
                {
                    let observed = known.local_protection(&read.key()).format;
                    return Some((read.context.clone(), observed.unwrap_or(format)));
                }
                let mut key = (ctx.to_owned(), n);
                let mut evidence = known.local_protection(&key);
                // An old fallback can be masked by either the original
                // writer or the newly observed preferred ID. Do not copy
                // protection into an unrelated context's identity.
                if !evidence.enabled && known.fallback.contains(&n) {
                    let alternate = match context {
                        None => Some(DEFAULT_CONTEXT),
                        Some(DEFAULT_CONTEXT) if read.is_none_or(|r| r.superseded(&known)) => {
                            Some(self.context())
                        }
                        _ => None,
                    };
                    if let Some(other) = alternate {
                        key.0 = other.to_owned();
                        evidence = known.local_protection(&key);
                    }
                }
                (key.0, evidence)
            }
            SchemaId::Guid(g) => (ctx.to_owned(), known.guid_protection(g)),
        };
        if !evidence.enabled
            || selective.is_some_and(|(has_metadata, dependencies)| {
                !evidence.conflict
                    && (has_metadata || evidence.metadata.is_none())
                    && known.dependencies_agree(dependencies, evidence.rules.as_deref())
            })
        {
            return None;
        }
        Some((ctx, evidence.format?))
    }

    fn check_version(
        &self,
        binding: &VersionBinding<'_>,
        version: Version,
        info: &SubjectVersionInfo,
        submitted: Option<&NewSchema>,
    ) -> Result<(), RegistryError> {
        let subject = binding.subject;
        if info.subject != subject.qualified()
            || info.version <= 0
            || matches!(version, Version::Number(n) if n != info.version)
            || info.id <= 0
        {
            return Err(self.invalid(
                &["subjects".into(), subject.qualified()],
                "unexpected subject, version or schema ID; check the registry context",
            ));
        }
        let mut evidence = Protection::observed(
            Some(&subject.context),
            info.schema_type,
            &info.schema,
            &info.references,
            info.rule_set.as_ref(),
            info.metadata.as_ref(),
        );
        // A match can omit the submitted rule. Retain it once the identity
        // checks pass, even if a later reference check rejects this writer.
        if let Some(schema) = submitted {
            evidence.merge(&Protection::submitted(&subject.context, schema));
        }
        lock(&self.protected_inputs).observe_local(
            &subject.context,
            info.id,
            info.guid.as_deref(),
            Some((info.subject.clone(), info.version)),
            evidence,
        );
        // A history GET can legitimately return a deleted document. It is
        // still evidence against the active slot, just as on GET or lookup
        // routes where the document itself must be rejected.
        if info.deleted {
            let request = &binding.request;
            request.record_missing_number(&mut lock(&request.versions), info.version);
        }
        // Browsers turn these into clickable subjects. Retain the protection
        // evidence above but never cache or display a redirected reference.
        let invalid = |reason: &str| {
            if submitted.is_some() {
                // A POST claims to match the submitted bindings. This is a
                // writer conflict, not an unavailable registration version.
                RegistryError::WriterConflict(format!("{subject}@{} ({reason})", info.version))
            } else {
                self.invalid(&["subjects".into(), subject.qualified()], reason)
            }
        };
        check_pins(&info.references).map_err(invalid)?;
        for reference in &info.references {
            Subject::parse_checked(&reference.subject, Some(&subject.context))
                .map_err(|_| invalid("invalid subject in schema reference"))?;
        }
        Ok(())
    }

    // ---- subjects and versions ----

    /// Lists distinct, canonically qualified subjects. None lists all contexts
    /// returned by the registry; Some(".") lists only the default context.
    pub async fn subjects(
        &self,
        context: Option<&str>,
        deleted: bool,
    ) -> Result<Vec<String>, RegistryError> {
        let scope = context
            .map(parse_context)
            .transpose()
            .map_err(RegistryError::Config)?;
        // A literal dot segment is removed by URL parsers. Both None and
        // Some(".") use /subjects, which can include every context.
        let path = context_path(scope.as_deref().unwrap_or(DEFAULT_CONTEXT), &["subjects"]);
        let names: Vec<String> = self.get(&path, &flag("deleted", deleted)).await?;
        let mut seen = HashSet::new();
        Ok(names
            .into_iter()
            // A catalog can omit unusable names. The owners of a specific ID,
            // on the other hand, must be complete within their context.
            .filter_map(|name| scoped_subject(&name, scope.as_deref()).ok().flatten())
            .filter(|name| seen.insert(name.clone()))
            .collect())
    }

    fn observe_active_version(&self, subject: &str, version: i32) {
        // ID lookups can list many owners. Only track lower bounds for
        // subjects the client is already watching.
        if let Some(generation) = lock(&self.versions).get(subject) {
            lock(&generation.versions).observe_active_version(version);
        }
    }

    /// Active version numbers, or the full history including soft deletions.
    pub async fn versions(
        &self,
        subject: &Subject,
        deleted: bool,
    ) -> Result<Vec<i32>, RegistryError> {
        let request = self.version_binding(subject)?.request;
        let name = subject.qualified();
        let result = self
            .get::<Vec<i32>>(&["subjects", &name, "versions"], &flag("deleted", deleted))
            .await;
        // Never narrow a malformed list to a different set of deletion targets.
        if result
            .as_ref()
            .is_ok_and(|list| list.iter().any(|&v| v <= 0))
        {
            return Err(self.invalid(
                &["subjects".into(), name, "versions".into()],
                "expected positive subject versions; check the registry response",
            ));
        }
        // Inclusive history cannot establish an active head, but an explicit
        // missing subject rules out its active versions too.
        match &result {
            Ok(list) if !deleted => request.record_list(&mut lock(&request.versions), list),
            Err(e) => request.observe_miss(e, None),
            _ => {}
        }
        result
    }

    // Call only for the same qualified subject and version. Two registry
    // endpoints may omit a GUID or spell it differently, but neither a new
    // ID nor a changed writer (including its child bindings) is safe to use.
    fn same_version_writer(previous: &SubjectVersionInfo, current: &SubjectVersionInfo) -> bool {
        let different_guid = previous
            .guid
            .as_deref()
            .zip(current.guid.as_deref())
            .is_some_and(|(a, b)| Uuid::parse_str(a).ok() != Uuid::parse_str(b).ok());
        previous.id == current.id
            && !different_guid
            && previous.schema_type == current.schema_type
            && previous.schema == current.schema
            && same_bindings(
                &Subject::parse(&current.subject, None).context,
                &previous.references,
                &current.references,
            )
    }

    fn version_conflict(&self, name: &str, version: i32) -> RegistryError {
        self.invalid(
            &[
                "subjects".into(),
                name.into(),
                "versions".into(),
                version.to_string(),
            ],
            VERSION_CONFLICT,
        )
    }

    pub(crate) fn version_binding<'a>(
        &self,
        subject: &'a Subject,
    ) -> Result<VersionBinding<'a>, RegistryError> {
        subject.validate().map_err(RegistryError::Config)?;
        let name = subject.qualified();
        let url = format!("{}/subjects/{name}/versions", self.url());
        let mut versions = lock(&self.versions);
        let generation = versions.entry(name.clone()).or_default();
        let snapshot = lock(&generation.versions);
        let owners = self.owner_lists(&subject.context);
        Ok(VersionBinding {
            subject,
            latest: false,
            pending: None,
            request: VersionRequest {
                owner_revision: owners.revision.load(Ordering::Acquire),
                owners,
                owner_name: name.into(),
                unknown: None,
                unversioned: None,
                versions: generation.versions.clone(),
                attached: Arc::downgrade(&generation.attached),
                revision: snapshot.revision,
                publication: snapshot.publication,
                head_revision: snapshot.head_revision,
            },
            url,
        })
    }

    // The local read and any global verification can race other GETs. Protect
    // both identities first; only successful checks may publish a writer.
    fn confirm_writer(
        &self,
        read: &NumericRead,
        proof: Option<&CodecProof>,
        typed: &TypedWriter,
        schema: &Schema,
    ) -> Result<(), RegistryError> {
        let guid = schema
            .guid
            .as_deref()
            .map(Uuid::parse_str)
            .transpose()
            .map_err(|_| {
                self.invalid(
                    &["schemas".into(), "ids".into(), read.id.to_string()],
                    "invalid schema GUID; check the registry context",
                )
            })?;
        let writer = match proof {
            Some(proof) => proof.root().writer,
            None => Fingerprint::of(&read.context, schema)?,
        };
        // Always acquire the version lock before the numeric/protection lock.
        // An ID-only root still participates in proof.check(), but it cannot
        // establish an alias for any particular numbered slot.
        let root = proof
            .and_then(|p| p.versions.root.as_ref())
            .filter(|pin| pin.number.is_some());
        let slots = root.and_then(|pin| pin.versions.upgrade());
        let mut versions = slots.as_deref().map(lock);
        let mut known = lock(&self.protected_inputs);
        // A superseded fallback is not a dispute about the default writer.
        self.check_preference(&known, read)?;
        let key = read.key();
        let evidence = Protection {
            enabled: Contract::enabled(schema.rule_set.as_ref()),
            format: Some(schema.schema_type),
            ..Default::default()
        };
        let identity = root.and_then(|pin| pin.owner(versions.as_deref_mut()?));
        // Never certify a replacement slot, even if its ID and GUID match.
        let conflict = proof
            .and_then(|p| p.check_locked(&mut known).err())
            .or_else(|| {
                root.filter(|_| identity.as_ref().is_none_or(|v| !v.agrees(read.id, guid)))
                    .map(VersionPin::conflict)
            });
        if let Some(error) = conflict {
            known.record(
                Some(key),
                None,
                Protection {
                    conflict: true,
                    ..evidence
                },
            );
            return Err(error);
        }
        if known.revision(&key) != read.revision
            || known.numeric.get(&key).is_some_and(|state| state.disputed)
            || known.numeric_conflict(&key, guid, writer, schema, Some(typed))
        {
            known.record(
                Some(key.clone()),
                None,
                Protection {
                    conflict: true,
                    ..evidence
                },
            );
            return Err(self.numeric_conflict(read.id));
        }
        if let Some(g) = guid
            && !known
                .global
                .entry(g)
                .or_default()
                .confirm(&read.context, writer, typed)
        {
            known.invalidate_numeric(&key);
            // The global authority disproved this version's claim: it must not
            // keep vetoing independent reads of the ID. Protection and the
            // other owners stay.
            if let Some(owner) = identity {
                known.withdraw_version_claim(&key, owner);
            }
            return Err(self.guid_conflict(g));
        }
        let denied = !known.by_id.contains_key(&key);
        let state =
            known.publish_writer(&key, guid, writer, NumericWriter::Certified(typed.clone()));
        if let Some(proof) = proof {
            state
                .typed
                .get_or_insert_with(|| proof.root().typed.clone());
        }
        if denied
            && let Some(cached) = identity.as_ref().and_then(|v| v.cached.as_ref())
            && cached.info.schema_type == schema.schema_type
            && cached.info.schema == schema.schema
            && cached.info.references == schema.references
        {
            state.selector = Arc::downgrade(&cached.info);
        }
        if let Some(g) = guid {
            state.verified = Some(g);
            state.publish_guid(g);
            if let Some(identity) = identity {
                identity.learn_guid(Some(g));
            }
        }
        known.record(Some(key), guid, evidence);
        Ok(())
    }

    pub(crate) async fn writer_version(
        &self,
        binding: &VersionBinding<'_>,
        version: Version,
        proof: &mut VersionProof,
    ) -> Result<Arc<SubjectVersionInfo>, RegistryError> {
        self.fetch_version(binding, version, VersionRead::Writer(proof))
            .await
    }

    /// One version of a subject. Numbered versions are cached.
    pub async fn version(
        &self,
        subject: &Subject,
        version: Version,
        deleted: bool,
    ) -> Result<Arc<SubjectVersionInfo>, RegistryError> {
        self.fetch_version(
            &self.version_binding(subject)?,
            version,
            VersionRead::Browse { deleted },
        )
        .await
    }

    async fn fetch_version(
        &self,
        binding: &VersionBinding<'_>,
        version: Version,
        read: VersionRead<'_>,
    ) -> Result<Arc<SubjectVersionInfo>, RegistryError> {
        let subject = binding.subject;
        let name = subject.qualified();
        let deleted = matches!(read, VersionRead::Browse { deleted: true });
        let writer = matches!(read, VersionRead::Writer(_));
        let (budget, pending, proof) = match read {
            VersionRead::Dependency(budget, pending, proof) => {
                (Some(budget), Some(pending), Some(proof))
            }
            VersionRead::Stored(budget) => (Some(budget), None, None),
            VersionRead::Writer(proof) => (None, None, Some(proof)),
            VersionRead::Browse { .. } => (None, None, None),
        };
        let browse = proof.is_none();
        let dependency = pending.is_some();
        let latest = (version == Version::Latest).then(|| VersionRequest {
            unknown: Some(lock(&binding.request.versions).watch_unknown(true, None)),
            ..binding.request.clone()
        });
        let request = latest.as_ref().unwrap_or(&binding.request);
        let observe = |number, tokens, children| {
            if let Some(proof) = proof {
                proof.extend(children);
                let pin = binding.numbered_pin(number, tokens);
                if writer {
                    proof.root = Some(pin);
                } else {
                    proof.dependencies.push(pin);
                }
            }
        };
        let mut watch = if let Version::Number(n) = version {
            let mut versions = lock(&request.versions);
            if !request.current(&versions, n) {
                return Err(self.version_conflict(&name, n));
            }
            if let Some(identity) = versions.entries.get(&n) {
                identity.check_usage(dependency, subject, n)?;
                if let Some(hit) = identity.cached.as_ref().filter(|hit| hit.numbered) {
                    if let Some(budget) = budget {
                        budget.charge(0, hit.response_bytes)?;
                    }
                    observe(n, identity.tokens(dependency), VersionProof::default());
                    return Ok(hit.info.clone());
                }
            }
            versions.watch(n)
        } else {
            None
        };
        let (info, response_bytes) = self
            .send_bounded::<SubjectVersionInfo>(
                Method::GET,
                &["subjects", &name, "versions", &version.as_path()],
                &flag("deleted", deleted),
                None,
                budget,
                Operation::Plain,
            )
            .await
            .inspect_err(|error| {
                drop(watch.take());
                // A missing number is definitive even in history. A missing
                // history alias alone says nothing about the active head.
                let requested = (!deleted || version != Version::Latest).then_some(version);
                request.observe_miss(error, requested);
            })?;
        self.check_version(binding, version, &info, None)?;
        // A dependency never goes through the encoder's alias verifier. Do
        // not let a malformed GUID bypass validation and reach compilation.
        let Ok(guid) = info.guid.as_deref().map(Uuid::parse_str).transpose() else {
            if writer {
                // Direct selectors must still learn protection reported only
                // by the ID endpoint, even if this lookup cannot be used.
                let _ = self.schema_by_id(&subject.context, info.id).await;
            }
            return Err(self.invalid(
                &["subjects".into(), name],
                "invalid schema GUID; check the registry context",
            ));
        };
        if info.deleted && !deleted {
            return Err(self.invalid(
                &["subjects".into(), name],
                "unexpected deleted schema version",
            ));
        }
        let info = Arc::new(info);
        if info.deleted {
            return Ok(info);
        }
        let comparison = {
            let mut versions = lock(&request.versions);
            if !request.current(&versions, info.version) {
                // A browser may finish displaying its pre-delete snapshot, but
                // never let it seed the active cache or certify a writer.
                if browse
                    && (request.attached.strong_count() == 0
                        || matches!(
                            request.change(&versions, info.version),
                            Some(VersionChange::Deleted)
                        ))
                {
                    return Ok(info);
                }
                return Err(self.version_conflict(&name, info.version));
            }
            // An inclusive history query can return a deleted head. Nor is
            // a numbered cache hit above fresh evidence about active versions.
            if !deleted {
                match version {
                    Version::Latest => versions.observe_latest(Some(info.version)),
                    Version::Number(n) => versions.observe_active_version(n),
                }
            }
            if let Some(identity) = versions.entries.get(&info.version) {
                identity.check_usage(dependency, subject, info.version)?;
                identity
                    .cached
                    .as_ref()
                    .is_none_or(|previous| {
                        !identity.agrees(info.id, guid)
                            || !Self::same_version_writer(&previous.info, &info)
                    })
                    .then(|| {
                        let key = (subject.context.clone(), info.id);
                        let check = GetComparison {
                            prior: identity.observed(),
                            cached: identity.cached.is_some(),
                            revision: lock(&self.protected_inputs).revision(&key),
                        };
                        (check, identity.tokens(dependency))
                    })
            } else {
                None
            }
        };
        let mut children = VersionProof::default();
        if let Some((check, tokens)) = comparison.as_ref() {
            let prior = &check.prior;
            if prior.id != info.id
                || prior.guid.zip(guid).is_some_and(|(a, b)| a != b)
                || prior.schema_type != info.schema_type
                || !same_bindings(&subject.context, &prior.references, &info.references)
            {
                return Err(self.dispute_get(request, subject, check, &info));
            }
            if prior.schema.as_ref() != info.schema {
                if let Some(pending) = pending {
                    // This slot is rechecked in postorder after its children.
                    observe(info.version, tokens.clone(), VersionProof::default());
                    pending.insert(
                        (name, info.version),
                        (check.clone(), request.clone(), response_bytes),
                    );
                    return Ok(info);
                }
                children = Box::pin(writer::same_submission(self, binding, check, &info)).await?;
            }
        }
        let tokens = self.publish_version(
            request,
            dependency,
            &children,
            comparison.as_ref().map(|(check, _)| &check.prior),
            CachedVersion {
                info: info.clone(),
                writer: Fingerprint::new(
                    &subject.context,
                    info.schema_type,
                    &info.schema,
                    &info.references,
                )?,
                response_bytes,
                numbered: matches!(version, Version::Number(_)),
            },
        )?;
        observe(info.version, tokens, children);
        Ok(info)
    }

    fn dispute_get(
        &self,
        request: &VersionRequest,
        subject: &Subject,
        check: &GetComparison,
        info: &SubjectVersionInfo,
    ) -> RegistryError {
        let mut versions = lock(&request.versions);
        if !request.current(&versions, info.version) {
            return self.version_conflict(&info.subject, info.version);
        }
        let prior = &check.prior;
        // A JSON rewrite can fail only as an import. Do not revoke an
        // equivalent standalone writer for a portability restriction.
        let reported = WriterEvidence {
            kind: Some(info.schema_type),
            text: Some(&info.schema),
            references: Some(&info.references),
        };
        let guid = info.guid.as_deref().and_then(|s| Uuid::parse_str(s).ok());
        if prior.id == info.id
            && (prior.schema_type != SchemaType::Json
                || prior.guid.zip(guid).is_some_and(|(a, b)| a != b)
                || reported.compare(
                    &subject.context,
                    (prior.schema_type, &prior.schema, &prior.references),
                ) == mutation::Disclosure::Conflict)
        {
            let key = (subject.context.clone(), info.id);
            lock(&self.protected_inputs).dispute_numeric(&key, check.revision);
        }
        if check.cached {
            versions.invalidate(info.version, VersionChange::ConflictingGets);
            self.version_conflict(&info.subject, info.version)
        } else {
            versions.invalidate(info.version, VersionChange::ConflictingPost);
            RegistryError::WriterConflict(format!("{subject}@{}", info.version))
        }
    }

    fn publish_version(
        &self,
        request: &VersionRequest,
        dependency: bool,
        proof: &VersionProof,
        prior: Option<&VersionObservation>,
        reply: CachedVersion,
    ) -> Result<(Weak<()>, Weak<()>), RegistryError> {
        let info = &reply.info;
        let scope = prior.map_or(JsonScope::Any, |post| {
            JsonScope::from_spelling(post.schema_type, &post.schema, &info.schema)
        });
        let guid = info.guid.as_deref().and_then(|s| Uuid::parse_str(s).ok());
        let mut versions = lock(&request.versions);
        proof.check()?;
        if !request.current(&versions, info.version) {
            return Err(self.version_conflict(&info.subject, info.version));
        }
        let number = info.version;
        if let Some(identity) = versions.entries.get_mut(&number) {
            if let Some(previous) = &identity.cached {
                if !identity.agrees(info.id, guid)
                    || (!Self::same_version_writer(&previous.info, info)
                        && prior != Some(&identity.observed()))
                {
                    // Neither disputed response should poison a corrected retry.
                    versions.invalidate(info.version, VersionChange::ConflictingGets);
                    return Err(self.version_conflict(&info.subject, info.version));
                }
            } else if prior != Some(&identity.observed()) {
                // A concurrent POST was not part of the normalization check.
                if !identity.agrees(info.id, guid) {
                    versions.invalidate(info.version, VersionChange::ConflictingPost);
                }
                return Err(RegistryError::WriterConflict(format!(
                    "{}@{}",
                    info.subject, info.version
                )));
            }
            if identity.merge_scope(scope).is_none() {
                versions.invalidate(info.version, VersionChange::ConflictingPost);
                return Err(RegistryError::WriterConflict(format!(
                    "{}@{}",
                    info.subject, info.version
                )));
            }
            if dependency && identity.scope == JsonScope::StandaloneOnly {
                return Err(RegistryError::WriterConflict(format!(
                    "{}@{}",
                    info.subject, info.version
                )));
            }
            identity.learn_guid(guid);
            if identity
                .cached
                .as_ref()
                .is_none_or(|previous| !previous.numbered)
            {
                identity.cached = Some(reply);
                identity.post = None;
            }
        } else {
            if prior.is_some() {
                return Err(self.version_conflict(&info.subject, info.version));
            }
            let identity = VersionIdentity {
                publication: 0,
                slot: Arc::new(()),
                claim: Arc::new(()),
                dependency: versions
                    .unobserved
                    .remove(&number)
                    .map(|pending| pending.dependency)
                    .unwrap_or_default(),
                missing_guid: None,
                id: info.id,
                scope: JsonScope::Any,
                guid,
                cached: Some(reply),
                post: None,
            };
            versions.entries.insert(number, identity);
        }
        versions.published(number);
        let identity = &versions.entries[&number];
        if identity.guid.is_some() {
            let owner = Subject::parse(&request.owner_name, None);
            identity.observe_guid(&request.attached, &owner.context, &self.protected_inputs);
        }
        Ok(identity.tokens(dependency))
    }

    /// Schema IDs referencing a subject version.
    pub async fn referenced_by(
        &self,
        subject: &Subject,
        version: Version,
    ) -> Result<Vec<i32>, RegistryError> {
        subject.validate().map_err(RegistryError::Config)?;
        self.get(
            &[
                "subjects",
                &subject.qualified(),
                "versions",
                &version.as_path(),
                "referencedby",
            ],
            &[],
        )
        .await
    }

    // ---- schemas by ID / GUID ----

    fn numeric_conflict(&self, id: i32) -> RegistryError {
        self.invalid(
            &["schemas".into(), "ids".into(), id.to_string()],
            "conflicting writers for the same schema ID; check the registry and context",
        )
    }

    fn check_preference(
        &self,
        known: &ProtectedInputs,
        read: &NumericRead,
    ) -> Result<(), RegistryError> {
        if read.superseded(known) {
            return Err(self.invalid(
                &["schemas".into(), "ids".into(), read.id.to_string()],
                "schema ID may have appeared in the preferred context; resolve it again before using the default writer",
            ));
        }
        Ok(())
    }

    pub(crate) fn fallback_protected(&self, read: &NumericRead) -> bool {
        read.preferred.as_ref().is_some_and(|(key, _)| {
            let known = lock(&self.protected_inputs);
            read.uncertain_protection(&known).is_some()
                || (read.superseded(&known) && known.local_protection(key).enabled)
        })
    }

    pub(crate) fn check_numeric(&self, read: &NumericRead) -> Result<(), RegistryError> {
        let known = lock(&self.protected_inputs);
        self.check_preference(&known, read)?;
        if known.revision(&read.key()) != read.revision {
            return Err(self.numeric_conflict(read.id));
        }
        Ok(())
    }

    pub(crate) fn numeric_read(
        &self,
        context: &str,
        id: i32,
    ) -> Result<NumericRead, RegistryError> {
        if id <= 0 {
            return Err(RegistryError::Config(
                "expected a positive schema ID".into(),
            ));
        }
        let context = parse_context(context).map_err(RegistryError::Config)?;
        let revision = lock(&self.protected_inputs).revision(&(context.clone(), id));
        Ok(NumericRead {
            context,
            id,
            revision,
            preferred: None,
        })
    }

    /// Schema by ID in `context` (IDs are only unique per context). Cached.
    pub async fn schema_by_id(&self, context: &str, id: i32) -> Result<Arc<Schema>, RegistryError> {
        Ok(self.inspect_id(context, id).await?.into_schema().1)
    }

    // Browsers do not compile a codec or fetch the global writer. They must
    // still check both fresh and cached responses against any known authority.
    // Codec callers reconcile *all* replies, including protection, separately.
    // Resolve a required typed comparison outside the lock and repeat the
    // whole check: the authority and live owners can change during an import.
    fn inspection_needs_typed(
        &self,
        read: &NumericRead,
        schema: &Schema,
        typed: Option<&TypedWriter>,
    ) -> Result<bool, RegistryError> {
        let mut known = lock(&self.protected_inputs);
        self.check_preference(&known, read)?;
        let key = read.key();
        if known.revision(&key) != read.revision {
            return Err(self.numeric_conflict(read.id));
        }
        let Some(state) = known.numeric.get(&key) else {
            return Ok(false);
        };
        // A codec may have certified another spelling first. Compare the
        // inspected document, not that spelling or its possibly retired imports.
        let writer = if state.typed.is_some() {
            Fingerprint::of(&read.context, schema)?
        } else if let Some(writer) = state.writer {
            writer
        } else {
            return Ok(false);
        };
        let authoritative = known.cached_guid(&key).or(state.verified);
        let global_conflict = |guid| {
            known
                .global
                .get(&guid)
                .is_some_and(|authority| !authority.agrees(&read.context, writer))
        };
        let guid = if let Some(owners) = &state.version_guids {
            if typed.is_none()
                && owners.needs_typed(&read.context, schema, authoritative, global_conflict)
            {
                return Ok(true);
            }
            // Observe matching live versions just like an ID-only codec, but
            // never publish their provisional GUID or dispute the ID for it.
            let writer = typed
                .cloned()
                .unwrap_or_else(|| TypedWriter::new(schema.binding(), Arc::default(), true));
            ObservedGuid::new(owners.clone(), read.context.as_str().into(), writer)
                .value(authoritative)?
        } else {
            authoritative
        };
        if let Some(guid) = guid
            && let Some(authority) = known.global.get(&guid)
            && !authority.agrees_cached(&read.context, writer, &Default::default(), typed)
        {
            if typed.is_none() && authority.bindings_match(&read.context, schema) {
                return Ok(true);
            }
            if authoritative.is_none() {
                return Err(RegistryError::WriterConflict("schema GUID".into()));
            }
            known.invalidate_numeric(&key);
            known.record(
                Some(key),
                None,
                Protection {
                    conflict: true,
                    ..Default::default()
                },
            );
            return Err(self.guid_conflict(guid));
        }
        Ok(false)
    }

    async fn inspect_numeric(
        &self,
        read: &NumericRead,
        schema: &Schema,
        typed: &mut Option<Box<crate::compiled::AliasProof>>,
    ) -> Result<(), RegistryError> {
        loop {
            if let Some(proof) = typed.as_ref() {
                proof.versions.check()?;
            }
            let writer = typed.as_ref().map(|proof| &proof.writer);
            if !self.inspection_needs_typed(read, schema, writer)? {
                return Ok(());
            }
            let resolve = crate::compiled::AliasProof::resolve(self, &read.context, schema);
            *typed = Some(Box::pin(resolve).await?);
        }
    }

    pub(crate) async fn read_numeric(
        &self,
        read: &NumericRead,
    ) -> Result<Arc<Schema>, RegistryError> {
        {
            let known = lock(&self.protected_inputs);
            self.check_preference(&known, read)?;
            let key = read.key();
            if known.revision(&key) != read.revision {
                return Err(self.numeric_conflict(read.id));
            }
            if let Some(hit) = known.by_id.get(&key) {
                return Ok(hit.clone());
            }
        }
        let id = read.id.to_string();
        let path = context_path(&read.context, &["schemas", "ids", &id]);
        let schema: Schema = self.get(&path, &[]).await?;
        self.publish_numeric(
            read,
            schema,
            #[cfg(test)]
            || {},
        )
    }

    fn publish_numeric(
        &self,
        read: &NumericRead,
        schema: Schema,
        #[cfg(test)] before_insert: impl FnOnce(),
    ) -> Result<Arc<Schema>, RegistryError> {
        let (ctx, id) = read.key();
        // Record protection on the requested identity, before checking any
        // claimed alias. Even a contradictory reply can protect a cached row.
        let wrong_id = schema.id.is_some_and(|returned| returned != id);
        let writer = Fingerprint::of(&ctx, &schema);
        let evidence = Protection::for_writer(
            Some(&ctx),
            schema.schema_type,
            Some(&writer),
            schema.rule_set.as_ref(),
            schema.metadata.as_ref(),
        );
        // Publish the numeric GUID and bump the protection generation under
        // one lock, so a concurrent mask check cannot cache the previous link.
        let mut known = lock(&self.protected_inputs);
        let invalid =
            |reason| self.invalid(&["schemas".into(), "ids".into(), id.to_string()], reason);
        if wrong_id {
            known.record(Some((ctx, id)), None, evidence);
            return Err(invalid("mismatched schema ID; check the registry context"));
        }
        known.observe_local(&ctx, id, schema.guid.as_deref(), None, evidence);
        self.check_preference(&known, read)?;
        let schema = Arc::new(schema);
        let Ok(guid) = schema.guid.as_deref().map(Uuid::parse_str).transpose() else {
            return Err(invalid("invalid schema GUID; check the registry context"));
        };
        let key = (ctx, id);
        if known.revision(&key) != read.revision {
            return Err(self.numeric_conflict(id));
        }
        check_pins(&schema.references).map_err(invalid)?;
        let writer = writer.map_err(|error| match error {
            RegistryError::ReferenceLimit => error,
            _ => invalid("invalid subject in schema reference"),
        })?;
        if known.numeric_conflict(&key, guid, writer, &schema, None) {
            return Err(self.numeric_conflict(id));
        }
        // An omitted GUID cannot retract one already published by a peer.
        // Even a reply that cannot replace the cache supplies a spelling.
        let replace = known
            .by_id
            .get(&key)
            .is_none_or(|s| s.guid.is_none() && guid.is_some());
        let state = known.publish_writer(&key, guid, writer, NumericWriter::Id(schema.clone()));
        if replace {
            #[cfg(test)]
            before_insert();
            state.disputed = false;
            if let Some(g) = guid {
                state.publish_guid(g);
            }
            known.by_id.insert(key, schema.clone());
        }
        Ok(schema)
    }

    /// Schema by ID, trying this client's context first, then the default context
    /// (RFC 0005). Returns the context it was found in.
    pub async fn schema_by_id_any_context(
        &self,
        id: i32,
    ) -> Result<(String, Arc<Schema>), RegistryError> {
        self.schema_by_id_in_context(&self.context, id).await
    }

    /// Use an explicit context, falling back only on a missing ID (404/40403).
    pub async fn schema_by_id_in_context(
        &self,
        context: &str,
        id: i32,
    ) -> Result<(String, Arc<Schema>), RegistryError> {
        Ok(self
            .inspect_id_with_fallback(context, id)
            .await?
            .into_schema())
    }

    pub(crate) async fn numeric_in_context(
        &self,
        context: &str,
        id: i32,
    ) -> Result<(NumericRead, Arc<Schema>), RegistryError> {
        let mut read = self.numeric_read(context, id)?;
        let schema = self.read_with_fallback(&mut read).await?;
        Ok((read, schema))
    }

    // Keep the miss on the read even if the default GET fails: the decoder
    // can still need that exact revision to protect the failed preparation.
    pub(crate) async fn read_with_fallback(
        &self,
        read: &mut NumericRead,
    ) -> Result<Arc<Schema>, RegistryError> {
        // Snapshot before the named GET: a delayed 404 cannot supersede a
        // concurrent registration or a successful GET in that context.
        let preferred = (read.context != DEFAULT_CONTEXT).then(|| {
            let key = read.key();
            let prior = lock(&self.protected_inputs).miss_revision(&key);
            (key, prior)
        });
        match self.read_numeric(read).await {
            Err(e) if e.is_schema_not_found() && read.context != DEFAULT_CONTEXT => {
                if read.context == self.context {
                    lock(&self.protected_inputs).fallback.insert(read.id);
                }
                *read = self.numeric_read(DEFAULT_CONTEXT, read.id)?;
                read.preferred = preferred;
                self.read_numeric(read).await
            }
            result => result,
        }
    }

    /// Schema by GUID (Confluent Platform 8 / Cloud). Cached.
    pub async fn schema_by_guid(&self, guid: Uuid) -> Result<Arc<Schema>, RegistryError> {
        if let Some(hit) = lock(&self.protected_inputs)
            .global
            .get(&guid)
            .and_then(|entry| entry.response.get())
        {
            return Ok(hit.clone());
        }
        let g = guid.to_string();
        let schema: Schema = match self.get(&["schemas", "guids", &g], &[]).await {
            Ok(s) => s,
            // A registry without the endpoint answers with a generic 404 (no
            // registry error code, or 404 itself); unknown GUIDs are 40403.
            Err(RegistryError::Api {
                status: 404, code, ..
            }) if code.is_none_or(|c| c == 404) => {
                return Err(RegistryError::GuidUnsupported { url: self.url() });
            }
            Err(e) => return Err(e),
        };
        let mut evidence = Protection::observed(
            None,
            schema.schema_type,
            &schema.schema,
            &schema.references,
            schema.rule_set.as_ref(),
            schema.metadata.as_ref(),
        );
        // Validate before publishing. Retain the protection of a rejected
        // response, but never let it supply a selective mask or a cache hit.
        let checked = self.check_global(guid, schema);
        let mut known = lock(&self.protected_inputs);
        let result = checked.and_then(|schema| {
            known
                .global
                .entry(guid)
                .or_default()
                .publish(&self.context, schema)
                .ok_or_else(|| self.guid_conflict(guid))
        });
        evidence.conflict = result.is_err();
        known.record(None, Some(guid), evidence);
        result
    }

    fn check_global(&self, guid: Uuid, mut schema: Schema) -> Result<Arc<Schema>, RegistryError> {
        let g = guid.to_string();
        let invalid = |reason| self.invalid(&["schemas".into(), "guids".into(), g.clone()], reason);
        // A numeric ID from the global endpoint is not context-verified.
        if schema.id.is_some_and(|id| id <= 0) {
            return Err(invalid("expected a positive schema ID; check the registry"));
        }
        if let Some(returned) = &schema.guid
            && Uuid::parse_str(returned).ok() != Some(guid)
        {
            return Err(invalid(
                "invalid or mismatched schema GUIDs; check the registry URL",
            ));
        }
        check_pins(&schema.references).map_err(invalid)?;
        ReferenceBudget::default()
            .edges(&schema.references, &self.context)
            .map_err(|error| match error {
                RegistryError::ReferenceLimit => error,
                _ => invalid("invalid subject in schema reference"),
            })?;
        schema.guid = Some(g);
        Ok(Arc::new(schema))
    }

    pub(crate) fn guid_conflict(&self, guid: Uuid) -> RegistryError {
        self.invalid(
            &["schemas".into(), "guids".into(), guid.to_string()],
            "conflicting writers for the same schema GUID; check the registry and context",
        )
    }

    /// Confirm after compilation. A failed attempt to resolve a GUID-only
    /// writer in the wrong context must not bind its relative imports there.
    pub(crate) fn confirm_codec(
        &self,
        context: &str,
        read: Option<&NumericRead>,
        versions: VersionProof,
        schema: &Schema,
        documents: Vec<ResolvedReference>,
    ) -> Result<CodecProof, RegistryError> {
        let proof = CodecProof::new(self, versions, read, schema, context, documents.into())?;
        if let Some(read) = read {
            self.confirm_writer(read, Some(&proof), &proof.root().typed, schema)?;
            return Ok(proof);
        }
        let guid = schema
            .guid
            .as_deref()
            .and_then(|g| Uuid::parse_str(g).ok())
            .ok_or_else(|| {
                self.invalid(&["schemas".into(), "guids".into()], "invalid schema GUID")
            })?;
        let writer = proof.root().writer;
        let mut known = lock(&self.protected_inputs);
        proof.check_locked(&mut known)?;
        if !known
            .global
            .entry(guid)
            .or_default()
            .confirm(context, writer, &proof.root().typed)
        {
            return Err(self.guid_conflict(guid));
        }
        Ok(proof)
    }

    /// Subject versions using schema `id`.
    pub async fn subjects_for_id(
        &self,
        context: &str,
        id: i32,
    ) -> Result<Vec<SubjectVersionRef>, RegistryError> {
        self.tracked_owners(context, id)
            .await
            .map(Arc::unwrap_or_clone)
    }

    pub(crate) async fn tracked_owners(
        &self,
        context: &str,
        id: i32,
    ) -> Result<Arc<Vec<SubjectVersionRef>>, RegistryError> {
        let ctx = parse_context(context).map_err(RegistryError::Config)?;
        let lists = self.owner_lists(&ctx);
        let pending = lists.begin();
        let id_s = id.to_string();
        let path = context_path(&ctx, &["schemas", "ids", &id_s, "versions"]);
        let owners: Vec<SubjectVersionRef> = self.get(&path, &[]).await?;
        let invalid = |message: &str| {
            self.invalid(
                &path.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
                message,
            )
        };
        let mut seen = HashSet::new();
        let mut refs = Vec::new();
        for owner in owners {
            if owner.version <= 0 {
                return Err(invalid(
                    "expected a positive subject version for the schema ID; check the registry response",
                ));
            }
            let Some(subject) = scoped_subject(&owner.subject, Some(&ctx)).map_err(|_| {
                invalid("invalid subject name for the schema ID; check the registry response")
            })?
            else {
                continue;
            };
            if seen.insert((subject.clone(), owner.version)) {
                refs.push(SubjectVersionRef {
                    subject,
                    version: owner.version,
                });
            }
        }
        let refs = Arc::new(refs);
        if !lists.publish(pending, &refs) {
            return Err(invalid(
                "schema subjects may have changed during lookup; refresh the list",
            ));
        }
        // A scoped owner establishes existence, not a particular writer.
        if ctx != DEFAULT_CONTEXT && !refs.is_empty() {
            lock(&self.protected_inputs).observe_id((ctx, id));
        }
        for owner in refs.iter() {
            self.observe_active_version(&owner.subject, owner.version);
        }
        Ok(refs)
    }

    // ---- registration and compatibility ----

    // The dispatched attempt has already captured protection, even for
    // contradictory writers and when the calling future was dropped.
    async fn register_response(
        &self,
        post: WriterPost<'_>,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Registered, RegistryError> {
        let subject = post.binding.subject;
        let (mut registered, _) = self
            .send_bounded::<Registered>(
                Method::POST,
                &["subjects", &subject.qualified(), "versions"],
                &flag("normalize", normalize),
                Some(&schema.body()),
                None,
                Operation::Writer(post),
            )
            .await?;
        if !registered.identifies(&subject.qualified()) {
            return Err(self.invalid(
                &["subjects".into(), subject.qualified(), "versions".into()],
                "unexpected registration subject or schema ID; check the registry context",
            ));
        }
        registered.version = registered.version.filter(|v| *v > 0);
        let (_, _, references) = registered.writer_binding(schema);
        check_pins(references)
            .map_err(|reason| RegistryError::WriterConflict(format!("{subject} ({reason})")))?;
        if registered.deleted {
            return Err(RegistryError::WriterConflict(format!(
                "{subject} (registration returned a deleted version)"
            )));
        }
        Ok(registered)
    }

    async fn lookup_response(
        &self,
        post: WriterPost<'_>,
        schema: &NewSchema,
        normalize: bool,
        registered_id: Option<i32>,
    ) -> Result<SubjectVersionInfo, RegistryError> {
        let binding = post.binding;
        let subject = binding.subject;
        let (found, _) = self
            .send_bounded(
                Method::POST,
                &["subjects", &subject.qualified()],
                &flag("normalize", normalize),
                Some(&schema.body()),
                None,
                Operation::Writer(post),
            )
            .await?;
        // Retain protection before rejecting deleted history. These POSTs
        // only ask for active writers, including during ID-only recovery.
        let checked = self.check_version(binding, Version::Latest, &found, Some(schema));
        if found.deleted {
            return Err(RegistryError::WriterConflict(format!(
                "{subject}@{} (lookup returned a deleted version)",
                found.version
            )));
        }
        // A valid active row is evidence about its own writer even if it
        // cannot establish the registered version. Ignore invalid different-ID
        // rows for writer verification, but keep the mismatch diagnosis.
        checked.map_err(|error| {
            if registered_id.is_some_and(|id| id != found.id) {
                self.lookup_id_mismatch(subject)
            } else {
                error
            }
        })?;
        Ok(found)
    }

    fn lookup_id_mismatch(&self, subject: &Subject) -> RegistryError {
        self.invalid(
            &["subjects".into(), subject.qualified()],
            "lookup returned a different schema ID after registration; check the registered version",
        )
    }

    /// Checks a schema against a subject version (verbose messages when supported).
    pub async fn check_compatibility(
        &self,
        subject: &Subject,
        version: Version,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Compatibility, RegistryError> {
        self.writer_checks()
            .check_compatibility(subject, version, schema, normalize)
            .await
    }

    // ---- config and mode ----

    /// Compatibility level of a subject (or the context/global level with `None`).
    /// With `inherit`, falls back to the global level (`defaultToGlobal`).
    pub async fn compatibility_level(
        &self,
        subject: Option<&Subject>,
        inherit: bool,
    ) -> Result<String, RegistryError> {
        let path = config_path("config", subject)?;
        let v: Value = self
            .get(&as_refs(&path), &flag("defaultToGlobal", inherit))
            .await?;
        v.get("compatibilityLevel")
            .or_else(|| v.get("compatibility"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| self.invalid(&path, "no compatibilityLevel in response"))
    }

    pub async fn set_compatibility_level(
        &self,
        subject: Option<&Subject>,
        level: &str,
    ) -> Result<String, RegistryError> {
        let path = config_path("config", subject)?;
        let body = serde_json::json!({ "compatibility": level });
        let v: Value = self
            .send(Method::PUT, &as_refs(&path), &[], Some(&body))
            .await?;
        Ok(v.get("compatibility")
            .or_else(|| v.get("compatibilityLevel"))
            .and_then(Value::as_str)
            .unwrap_or(level)
            .to_string())
    }

    /// Removes a subject-level compatibility setting so it inherits again.
    pub async fn delete_compatibility_level(&self, subject: &Subject) -> Result<(), RegistryError> {
        self.delete_override("config", subject).await
    }

    /// Mode (READWRITE, READONLY, IMPORT) of a subject or the context/global level.
    pub async fn mode(
        &self,
        subject: Option<&Subject>,
        inherit: bool,
    ) -> Result<String, RegistryError> {
        let path = config_path("mode", subject)?;
        let v: Value = self
            .get(&as_refs(&path), &flag("defaultToGlobal", inherit))
            .await?;
        v.get("mode")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| self.invalid(&path, "no mode in response"))
    }

    pub async fn set_mode(
        &self,
        subject: Option<&Subject>,
        mode: &str,
        force: bool,
    ) -> Result<String, RegistryError> {
        let path = config_path("mode", subject)?;
        let body = serde_json::json!({ "mode": mode });
        let v: Value = self
            .send(
                Method::PUT,
                &as_refs(&path),
                &flag("force", force),
                Some(&body),
            )
            .await?;
        Ok(v.get("mode")
            .and_then(Value::as_str)
            .unwrap_or(mode)
            .to_string())
    }

    /// Removes a subject-level mode so it inherits again.
    pub async fn delete_mode(&self, subject: &Subject) -> Result<(), RegistryError> {
        self.delete_override("mode", subject).await
    }

    async fn delete_override(&self, kind: &str, subject: &Subject) -> Result<(), RegistryError> {
        let path = config_path(kind, Some(subject))?;
        if path.len() == 1 {
            return Err(RegistryError::Config(
                "a global setting cannot inherit".into(),
            ));
        }
        let result: Result<Value, _> = self.send(Method::DELETE, &as_refs(&path), &[], None).await;
        result.map(|_| ()).map_err(|mut e| {
            // Confluent 8.4.1 also returns 40401 on a second reset of an
            // existing subject. It doesn't prove which resource is missing.
            if let RegistryError::Api {
                status: 404,
                code: Some(40401),
                message,
                ..
            } = &mut e
            {
                *message =
                    "setting or subject not found; check the current setting before retrying"
                        .into();
            }
            e
        })
    }

    // ---- misc ----

    /// Schema contexts (`.` is the default context).
    pub async fn contexts(&self) -> Result<Vec<String>, RegistryError> {
        // Browsers use these as selectable scopes. Never offer an invalid
        // registry spelling under the name of a different target.
        let names: Vec<String> = self.get(&["contexts"], &[]).await?;
        Ok(names.iter().filter_map(|s| parse_context(s).ok()).collect())
    }

    /// Schema types the registry supports.
    pub async fn schema_types(&self) -> Result<Vec<String>, RegistryError> {
        self.get(&["schemas", "types"], &[]).await
    }

    /// Resolves references recursively, dependencies first, each subject version
    /// once. Keep distinct JSON and Protobuf names even when they identify
    /// the same subject version. Unqualified subjects use the given context.
    pub async fn resolve_references(
        &self,
        references: &[Reference],
        context: &str,
    ) -> Result<Vec<ResolvedReference>, RegistryError> {
        self.resolve_tracked(references, context)
            .await
            .map(|(docs, _)| docs)
    }

    pub(crate) async fn resolve_tracked(
        &self,
        references: &[Reference],
        context: &str,
    ) -> Result<(Vec<ResolvedReference>, VersionProof), RegistryError> {
        self.resolve_tracking(references, context, None).await
    }

    async fn resolve_tracking(
        &self,
        references: &[Reference],
        context: &str,
        recovery: Option<&Mutex<writer::RecoveryProgress>>,
    ) -> Result<(Vec<ResolvedReference>, VersionProof), RegistryError> {
        check_pins(references).map_err(|message| RegistryError::Config(message.into()))?;
        self.tracked_walk_references(references, context, &mut HashMap::new(), None, recovery)
            .await
            .map_err(|e| e.source)
    }

    /// Resolve file dependencies and replace latest selectors (-1) with the
    /// exact versions used for compilation. Never fetch latest outside the
    /// aggregate dependency budget, even to determine a version number.
    pub async fn resolve_file_references(
        &self,
        references: &mut [Reference],
        context: &str,
    ) -> Result<Vec<ResolvedReference>, ReferenceError> {
        self.pin_file_references(references, context)
            .await
            .map(|(docs, _)| docs)
    }

    // The one walk for file references: replaces latest selectors with the
    // versions read and returns the proof of those reads.
    async fn pin_file_references(
        &self,
        references: &mut [Reference],
        context: &str,
    ) -> Result<(Vec<ResolvedReference>, VersionProof), ReferenceError> {
        let mut latest = HashMap::new();
        let (docs, proof) = self
            .tracked_walk_references(references, context, &mut latest, None, None)
            .await?;
        for r in references.iter_mut().filter(|r| r.version <= 0) {
            r.version = latest[&Subject::parse(&r.subject, Some(context))];
        }
        Ok((docs, proof))
    }

    /// Pin a file's references and keep the proof of what was read. Latest
    /// selectors (-1) become the exact versions used for compilation. Returns
    /// the resolved documents for compiling the file. The result is bound to
    /// this client and `context`.
    pub async fn prepare_file(
        &self,
        mut schema: NewSchema,
        context: &str,
    ) -> Result<(PreparedSchema, Vec<ResolvedReference>), ReferenceError> {
        let context = parse_context(context).map_err(RegistryError::Config)?;
        let (docs, proof) = self
            .pin_file_references(&mut schema.references, &context)
            .await?;
        let prepared = PreparedSchema {
            schema,
            proof,
            dependencies: docs.clone(),
            client: Arc::downgrade(&self.identity),
            context,
        };
        Ok((prepared, docs))
    }

    // A fresh plan seeded with the file's own proof: every lookup,
    // registration, recovery and check re-verifies the dependencies read while
    // compiling, so a later conflicting read of any of them is never ignored.
    // Refuse before any request when the file belongs to another client or
    // context: its proof would not describe what this registry returns.
    fn checks_for(
        &self,
        subject: &Subject,
        prepared: &PreparedSchema,
    ) -> Result<WriterChecks<'_>, RegistryError> {
        let ours = prepared
            .client
            .upgrade()
            .is_some_and(|id| Arc::ptr_eq(&id, &self.identity));
        if !ours {
            return Err(RegistryError::Config(
                "this schema file was prepared by another registry client; prepare it again".into(),
            ));
        }
        if subject.context != prepared.context {
            return Err(RegistryError::Config(format!(
                "this schema file was prepared for context {}, not {}; prepare it again",
                prepared.context, subject.context
            )));
        }
        let mut checks = self.writer_checks();
        checks.proof = prepared.proof.clone();
        // Remember the dependencies' identities as a file import does, so an
        // owner reply that reuses a dependency's ID or GUID is refused.
        checks.seed(&prepared.dependencies)?;
        Ok(checks)
    }

    /// [`register`](Self::register) for a prepared file.
    pub async fn register_prepared(
        &self,
        subject: &Subject,
        prepared: &PreparedSchema,
        normalize: bool,
    ) -> Result<Registered, RegistryError> {
        self.checks_for(subject, prepared)?
            .register(subject, &prepared.schema, normalize)
            .await
    }

    /// [`lookup`](Self::lookup) for a prepared file.
    pub async fn lookup_prepared(
        &self,
        subject: &Subject,
        prepared: &PreparedSchema,
        normalize: bool,
    ) -> Result<SubjectVersionInfo, RegistryError> {
        self.checks_for(subject, prepared)?
            .lookup(subject, &prepared.schema, normalize)
            .await
    }

    /// [`registration_version`](Self::registration_version) for a prepared file.
    pub async fn registration_version_prepared(
        &self,
        subject: &Subject,
        prepared: &PreparedSchema,
        normalize: bool,
        registered: &Registered,
    ) -> Result<Option<i32>, RegistryError> {
        // The registration's own publication is checked by the plan.
        match self
            .checks_for(subject, prepared)?
            .registration_version(subject, &prepared.schema, normalize, registered)
            .await
        {
            Ok(v) => Ok(Some(v)),
            Err(e) if e.is_writer_error() => Err(e),
            Err(_) => Ok(None),
        }
    }

    /// [`check_compatibility`](Self::check_compatibility) for a prepared file.
    pub async fn check_compatibility_prepared(
        &self,
        subject: &Subject,
        version: Version,
        prepared: &PreparedSchema,
        normalize: bool,
    ) -> Result<Compatibility, RegistryError> {
        self.checks_for(subject, prepared)?
            .check_compatibility(subject, version, &prepared.schema, normalize)
            .await
    }

    async fn tracked_walk_references(
        &self,
        references: &[Reference],
        context: &str,
        latest: &mut HashMap<Subject, i32>,
        preflight: Option<&WriterChecks<'_>>,
        recovery: Option<&Mutex<writer::RecoveryProgress>>,
    ) -> Result<(Vec<ResolvedReference>, VersionProof), ReferenceError> {
        let mut proof = VersionProof::default();
        let mut out = Vec::new();
        let mut imports = ProtobufImports::default();
        // A node expanded via latest can satisfy another latest alias, but
        // must not suppress the first explicitly numbered lookup (or vice versa).
        let mut seen = HashMap::<_, SeenReference>::new();
        let mut pending = PendingVersions::new();
        // Preflight can expand a pin without collecting compiler documents.
        // Retain the exact list charged on that first visit until a pending
        // comparison needs the documents from the same subtree.
        let mut skipped = HashMap::new();
        // Each alias is charged once, even if it is emitted on a later visit.
        let mut bindings = HashMap::new();
        let mut walk = ReferenceWalk::default();
        let context = parse_context(context).map_err(RegistryError::Config)?;
        walk.expand(references, &context, 0)?;
        while let Some((r, ctx, depth, fetched)) = walk.stack.pop() {
            if depth > MAX_REFERENCE_DEPTH {
                return Err(RegistryError::ReferenceDepth(r.subject).into());
            }
            let subject = Subject::parse(&r.subject, Some(&ctx));
            let version = if r.version <= 0 {
                latest.get(&subject).copied().unwrap_or(-1)
            } else {
                r.version
            };
            let key = (subject.qualified(), version);
            let first = fetched.is_none() && (version <= 0 || walk.enter(&key, depth)?);
            // During import preflight, traverse pins already verified in this
            // plan without reading back an entire known subtree. A pending
            // normalization check still needs real documents for compilation.
            if fetched.is_none()
                && let Some(plan) = preflight
                && pending.is_empty()
                && let Some(writer) = plan.known_import(&subject, version, &mut proof)?
            {
                imports
                    .bind(&r.name, &subject, version)
                    .map_err(RegistryError::Config)?;
                if first {
                    let (_, _, children) = writer.binding();
                    walk.expand(children, &subject.context, depth + 1)?;
                    skipped.insert(key, writer);
                }
                continue;
            }
            let collect = preflight.is_none() || !pending.is_empty();
            let cached = seen.get(&key).filter(|v| r.version <= 0 || v.numbered);
            if fetched.is_none()
                && collect
                && let Some(previous) = cached
                && !previous.materialized
            {
                // Replay the paid edges once, not the GET. Revisit this
                // binding in postorder after collecting any skipped pins.
                proof.check()?;
                walk.stack
                    .push((r, ctx, depth, Some(previous.info.clone())));
                walk.queue(&previous.info.references, &subject.context, depth + 1);
                continue;
            }
            match fetched.or_else(|| cached.map(|v| v.info.clone())) {
                Some(info) => {
                    if info.schema_type == SchemaType::Protobuf {
                        imports
                            .bind(&r.name, &subject, info.version)
                            .map_err(RegistryError::Config)?;
                    } else if preflight.is_some() {
                        return Err(RegistryError::WriterConflict(format!(
                            "{subject}@{}",
                            info.version
                        ))
                        .into());
                    }
                    let mut dep = ResolvedReference {
                        name: r.name,
                        subject,
                        info,
                    };
                    // Latest and numbered can supply different spellings. Check
                    // each GET against the pinned children before deduplicating
                    // even an identical import name (or an Avro binding).
                    if let Some((check, request, response_bytes)) = pending.remove(&key) {
                        let prior = &check.prior;
                        let comparison = writer::same_dependency(prior, &dep, &out);
                        proof.check()?;
                        comparison.map_err(|error| {
                            if matches!(error, RegistryError::WriterConflict(_)) {
                                self.dispute_get(&request, &dep.subject, &check, &dep.info)
                            } else {
                                error
                            }
                        })?;
                        self.publish_version(
                            &request,
                            true,
                            &proof,
                            Some(prior),
                            CachedVersion {
                                info: dep.info.clone(),
                                writer: Fingerprint::new(
                                    &dep.subject.context,
                                    dep.info.schema_type,
                                    &dep.info.schema,
                                    &dep.info.references,
                                )?,
                                response_bytes,
                                numbered: r.version > 0,
                            },
                        )?;
                    }
                    let alias =
                        (dep.info.schema_type != SchemaType::Avro).then(|| dep.name.clone());
                    let binding = bindings.entry((key.clone(), alias));
                    if let Some(previous) = seen.get_mut(&key) {
                        previous.numbered |= r.version > 0;
                        previous.materialized |= collect;
                        if matches!(binding, std::collections::hash_map::Entry::Vacant(_)) {
                            // First use was charged as a complete HTTP response.
                            walk.budget.charge(0, previous.info.schema.len())?;
                            dep.info = previous.info.clone();
                        }
                    } else {
                        seen.insert(
                            key,
                            SeenReference {
                                info: dep.info.clone(),
                                numbered: r.version > 0,
                                materialized: collect,
                            },
                        );
                    }
                    let emitted = binding.or_insert(false);
                    if collect && !*emitted {
                        *emitted = true;
                        out.push(dep);
                    }
                }
                None => {
                    let version = if version <= 0 {
                        Version::Latest
                    } else {
                        Version::Number(version)
                    };
                    let info = self
                        .fetch_version(
                            &self.version_binding(&subject)?,
                            version,
                            VersionRead::Dependency(&mut walk.budget, &mut pending, &mut proof),
                        )
                        .await
                        .map_err(|source| ReferenceError {
                            latest: (depth == 0 && version == Version::Latest)
                                .then(|| subject.clone()),
                            source,
                        })?;
                    let resolved = (subject.qualified(), info.version);
                    if version == Version::Latest {
                        // Latest and numbered selectors share one subtree.
                        walk.enter(&resolved, depth)?;
                        latest.insert(subject.clone(), info.version);
                    }
                    walk.stack.push((r, ctx, depth, Some(info.clone())));
                    if seen.contains_key(&resolved) {
                        // fetch_version checked the bindings. Reuse the subtree
                        // only while its original generation is still pinned.
                        proof.check()?;
                    } else if let Some(prior) = skipped.remove(&resolved) {
                        // fetch_version verified the bindings against the pin.
                        // Collect children in postorder without counting the
                        // same edges twice or treating a POST as a cached GET.
                        proof.check()?;
                        walk.queue(prior.binding().2, &subject.context, depth + 1);
                    } else {
                        walk.expand(&info.references, &subject.context, depth + 1)?;
                        if let Some(progress) = recovery {
                            lock(progress).observe(self, &subject, &info)?;
                        }
                    }
                }
            }
        }
        proof.check()?;
        Ok((out, proof))
    }

    // ---- HTTP plumbing ----

    async fn get<T: DeserializeOwned>(
        &self,
        path: &[&str],
        query: &[(&str, String)],
    ) -> Result<T, RegistryError> {
        self.send(Method::GET, path, query, None).await
    }

    fn invalid(&self, path: &[String], message: &str) -> RegistryError {
        RegistryError::InvalidResponse {
            url: format!("{}/{}", self.url(), path.join("/")),
            message: message.to_string(),
        }
    }

    async fn send<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<T, RegistryError> {
        self.send_bounded(method, path, query, body, None, Operation::Plain)
            .await
            .map(|(value, _)| value)
    }

    fn expired(&self) -> RegistryError {
        RegistryError::Transport {
            url: self.url(),
            message: format!("no answer within {}s", self.deadline.as_secs_f64()),
        }
    }

    fn remaining(&self, started: Instant) -> Result<Duration, RegistryError> {
        let remaining = self.deadline.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            Err(self.expired())
        } else {
            Ok(remaining)
        }
    }

    async fn within_deadline<F: Future>(
        &self,
        started: Instant,
        wait: F,
    ) -> Result<F::Output, RegistryError> {
        tokio::time::timeout(self.remaining(started)?, wait)
            .await
            .map_err(|_| self.expired())
    }

    async fn send_bounded<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<&Value>,
        budget: Option<&mut ReferenceBudget>,
        operation: Operation<'_>,
    ) -> Result<(T, usize), RegistryError> {
        let mut attempt: u32 = 0;
        let mut token_refreshed = false;
        let started = operation.started();
        loop {
            self.remaining(started)?;
            let base = &self.bases[attempt as usize % self.bases.len()];
            let mut url = base.clone();
            if let Ok(mut segs) = url.path_segments_mut() {
                segs.pop_if_empty().extend(path);
            }
            if !query.is_empty() {
                url.query_pairs_mut()
                    .extend_pairs(query.iter().map(|(k, v)| (*k, v.as_str())));
            }
            let shown = redact(&url);
            let mut req = self
                .http
                .request(method.clone(), url)
                .header(reqwest::header::ACCEPT, ACCEPT);
            req = match &self.auth {
                RegistryAuth::None => req,
                RegistryAuth::Basic { username, password } => {
                    req.basic_auth(username, Some(password))
                }
                RegistryAuth::Bearer {
                    token,
                    logical_cluster,
                    identity_pool,
                } => {
                    let mut r = req.bearer_auth(token);
                    if let Some(lc) = logical_cluster {
                        r = r.header("target-sr-cluster", lc);
                    }
                    if let Some(p) = identity_pool {
                        r = r.header("Confluent-Identity-Pool-Id", p);
                    }
                    r
                }
                RegistryAuth::BearerSource(s) => {
                    let token = self
                        .within_deadline(started, s.token())
                        .await?
                        .map_err(|message| RegistryError::Token { message })?;
                    req.bearer_auth(token)
                }
                RegistryAuth::OAuth(o) => {
                    let token = self.within_deadline(started, self.oauth_token(o)).await??;
                    let mut r = req.bearer_auth(token);
                    if let Some(lc) = &o.logical_cluster {
                        r = r.header("target-sr-cluster", lc);
                    }
                    if let Some(p) = &o.identity_pool {
                        r = r.header("Confluent-Identity-Pool-Id", p);
                    }
                    r
                }
            };
            if let Some(b) = body {
                req = req
                    .header(reqwest::header::CONTENT_TYPE, CONTENT_TYPE)
                    .body(b.to_string());
            }
            tracing::debug!(method = %method, url = %shown, attempt, "schema registry request");
            // An ambiguous DELETE may already have succeeded. Retrying
            // /versions/latest could remove a second, different writer.
            // Fail over only before connecting or after an explicit refusal.
            let can_retry = attempt < self.retries;
            let response = operation.dispatch(self, req, started).await?;
            match response {
                Err(e) => {
                    let wait = backoff_wait(attempt, None);
                    if can_retry
                        && (e.is_connect()
                            || (method != Method::DELETE && (e.is_timeout() || e.is_request())))
                        && retry_fits(started.elapsed(), wait, self.deadline)
                    {
                        self.notify(&format!(
                            "schema registry {} not answering ({}); retrying ({}/{})",
                            redact(base),
                            if e.is_timeout() {
                                "timed out".to_string()
                            } else {
                                request_chain(e)
                            },
                            attempt + 1,
                            self.retries
                        ));
                        tokio::time::sleep(wait).await;
                        attempt += 1;
                        continue;
                    }
                    return Err(RegistryError::Transport {
                        url: redact(base),
                        message: request_chain(e),
                    });
                }
                Ok((resp, buffered)) => {
                    let status = resp.status();
                    let retry_after = resp
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.trim().parse::<u64>().ok());
                    if status == StatusCode::UNAUTHORIZED
                        && matches!(self.auth, RegistryAuth::OAuth(_))
                        && !token_refreshed
                    {
                        // The token may have been revoked or expired early.
                        operation.retrying();
                        token_refreshed = true;
                        *self.within_deadline(started, self.token.lock()).await? = None;
                        continue;
                    }
                    let wait = backoff_wait(attempt, retry_after);
                    if can_retry
                        && (status == StatusCode::TOO_MANY_REQUESTS
                            || (method != Method::DELETE && status.is_server_error()))
                        && retry_fits(started.elapsed(), wait, self.deadline)
                    {
                        operation.retrying();
                        self.notify(&format!(
                            "schema registry {} answered {status}; retrying ({}/{})",
                            redact(base),
                            attempt + 1,
                            self.retries
                        ));
                        tokio::time::sleep(wait).await;
                        attempt += 1;
                        continue;
                    }
                    let transport = |e| {
                        // The headers are sufficient to distinguish a refusal
                        // from a lost reply, even if the error body was cut off.
                        if matches!(operation, Operation::Delete(_)) && !status.is_success() {
                            api_error(&method, status, &[], shown.clone())
                        } else {
                            RegistryError::Transport {
                                url: shown.clone(),
                                message: request_chain(e),
                            }
                        }
                    };
                    // A dependency includes rules, metadata, children and the
                    // schema itself. Bound both fixed and chunked responses
                    // before buffering, deserializing or caching any version.
                    let mut resp = resp;
                    let mut bytes = Vec::new();
                    if let Some(b) = budget.as_ref()
                        && resp
                            .content_length()
                            .is_some_and(|n| n > (MAX_REFERENCE_BYTES - b.bytes) as u64)
                    {
                        return Err(RegistryError::ReferenceLimit);
                    }
                    if let Some(body) = buffered {
                        bytes = body.map_err(transport)?;
                    } else {
                        let mut budget = budget;
                        while let Some(chunk) = resp.chunk().await.map_err(transport)? {
                            if let Some(b) = &mut budget {
                                b.charge(0, chunk.len())?;
                            }
                            bytes.extend_from_slice(&chunk);
                        }
                    }
                    if status.is_success() {
                        return serde_json::from_slice(&bytes)
                            .map(|value| (value, bytes.len()))
                            .map_err(|e| RegistryError::InvalidResponse {
                                url: shown,
                                // A serde data error can quote the offending value, including
                                // a sensitive property. Report its location, not the value.
                                message: format!(
                                    "expected a valid registry response at line {}, column {}; check the registry URL and server logs",
                                    e.line(), e.column()
                                ),
                            });
                    }
                    return Err(api_error(&method, status, &bytes, shown));
                }
            }
        }
    }
}

/// An OAuth access token and when to stop using it.
struct CachedToken {
    token: String,
    refresh_at: std::time::Instant,
}

impl RegistryClient {
    /// A valid access token, fetched from the token endpoint when needed. The
    /// lock is held across the fetch so concurrent requests share one.
    async fn oauth_token(&self, o: &OAuthConfig) -> Result<String, RegistryError> {
        let mut cached = self.token.lock().await;
        if let Some(c) = cached.as_ref()
            && std::time::Instant::now() < c.refresh_at
        {
            return Ok(c.token.clone());
        }
        let fail = |message: String| RegistryError::OAuth {
            url: redact_url_text(&o.token_url),
            message,
        };
        let mut form = Url::parse("http://form.invalid/").map_err(|e| fail(e.to_string()))?;
        {
            let mut q = form.query_pairs_mut();
            q.append_pair("grant_type", "client_credentials")
                .append_pair("client_id", &o.client_id)
                .append_pair("client_secret", &o.client_secret);
            if let Some(s) = &o.scope {
                q.append_pair("scope", s);
            }
        }
        let resp = self
            .http
            .post(&o.token_url)
            .header(reqwest::header::ACCEPT, "application/json")
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(form.query().unwrap_or_default().to_string())
            .send()
            .await
            .map_err(|e| fail(request_chain(e)))?;
        let status = resp.status();
        let bytes = resp.bytes().await.map_err(|e| fail(request_chain(e)))?;
        let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        if !status.is_success() {
            // An identity provider can reflect the submitted client secret in
            // its description or error page. Only describe known OAuth codes.
            let detail = match json.get("error").and_then(Value::as_str) {
                Some("invalid_client") => "Bad client credentials (invalid_client)",
                Some("invalid_scope") => "Invalid scope (invalid_scope)",
                Some("unauthorized_client") => "Client is not authorized for this grant",
                Some("unsupported_grant_type") => "Client credentials grant is not supported",
                _ => "Token request failed",
            };
            return Err(fail(format!("HTTP {}: {detail}", status.as_u16())));
        }
        let token = json
            .get("access_token")
            .and_then(Value::as_str)
            .ok_or_else(|| fail("the response has no access_token".into()))?
            .to_string();
        let lifetime = json
            .get("expires_in")
            .and_then(Value::as_u64)
            .unwrap_or(300);
        // Refresh a minute early (or at 80% for short-lived tokens).
        // A huge value must not overflow Instant arithmetic.
        let lifetime = lifetime.min(30 * 86_400);
        let margin = 60.min(lifetime / 5);
        *cached = Some(CachedToken {
            token: token.clone(),
            refresh_at: std::time::Instant::now()
                .checked_add(Duration::from_secs(lifetime - margin))
                .unwrap_or_else(std::time::Instant::now),
        });
        Ok(token)
    }
}

fn api_error_code(body: &[u8]) -> Option<i64> {
    serde_json::from_slice::<Value>(body)
        .ok()?
        .get("error_code")?
        .as_i64()
}

fn api_error(method: &Method, status: StatusCode, body: &[u8], url: String) -> RegistryError {
    let code = api_error_code(body);
    // Confluent includes schema text in some errors. Proxies and custom
    // providers may echo the entire contract or credentials. Keep that text
    // out of the error itself, including Debug, source chains and warnings.
    // The first three digits of each known registry code must agree with
    // HTTP. Keep both numbers on a mismatch without suggesting the wrong fix.
    let message = match code.filter(|c| c / 100 == i64::from(status.as_u16())) {
        Some(40401) => "subject not found",
        Some(40402) => "version not found",
        Some(40403) => "schema not found",
        Some(40404) => "subject already soft-deleted",
        Some(40405) => "soft-delete the subject before deleting it permanently",
        Some(40406) => "version already soft-deleted",
        Some(40407) => "soft-delete the version before deleting it permanently",
        Some(40408) => "subject has no compatibility setting",
        Some(40409) => "subject has no mode setting",
        // A DELETE submitted no schema to diagnose or check for compatibility.
        _ if method == Method::DELETE && status == StatusCode::CONFLICT => {
            "deletion conflicts with registry state; check the subject and version"
        }
        Some(42201) if method == Method::DELETE => {
            "deletion refused; check the subject and version"
        }
        Some(40901) => "incompatible schema; run kaf schema check before registering",
        Some(42201) => "invalid schema; check the schema type and references",
        Some(42202) => "invalid version",
        Some(42203) => "invalid compatibility level",
        Some(42204) => "invalid registry mode",
        Some(42205) => "operation not permitted in the current registry mode",
        Some(42206) => "other schemas still reference this schema",
        _ => status
            .canonical_reason()
            .unwrap_or("request failed; check the registry logs"),
    };
    RegistryError::Api {
        status: status.as_u16(),
        code,
        message: message.into(),
        url,
    }
}

fn backoff_wait(attempt: u32, retry_after_secs: Option<u64>) -> Duration {
    let base = Duration::from_millis(200u64.saturating_mul(1 << attempt.min(6)));
    match retry_after_secs {
        Some(s) => Duration::from_secs(s.min(10)),
        None => base,
    }
}

/// A retry only happens if its wait ends inside the deadline; otherwise the
/// current (real) error is returned instead of sleeping into a misleading
/// "no answer" error.
fn retry_fits(elapsed: Duration, wait: Duration, deadline: Duration) -> bool {
    elapsed.saturating_add(wait) < deadline
}

fn flag(name: &'static str, on: bool) -> Vec<(&'static str, String)> {
    if on {
        vec![(name, "true".to_string())]
    } else {
        Vec::new()
    }
}

// Scoped endpoints can return local names, qualified names, or both. Never
// follow a foreign subject into another context for enrichment or export.
fn scoped_subject(name: &str, scope: Option<&str>) -> Result<Option<String>, String> {
    let subject = Subject::parse_checked(name, scope)?;
    if scope.is_some_and(|ctx| subject.context != ctx) {
        return Ok(None);
    }
    Ok(Some(subject.qualified()))
}

/// `/contexts/{ctx}/...` for non-default contexts.
fn context_path<'a>(ctx: &'a str, rest: &[&'a str]) -> Vec<&'a str> {
    let mut p = Vec::with_capacity(rest.len() + 2);
    if ctx != DEFAULT_CONTEXT {
        p.push("contexts");
        p.push(ctx);
    }
    p.extend_from_slice(rest);
    p
}

/// `config` / `config/{subject}`; a context root (`:.ctx:`) addresses the
/// context-level setting.
fn config_path(kind: &str, subject: Option<&Subject>) -> Result<Vec<String>, RegistryError> {
    let mut path = vec![kind.to_string()];
    if let Some(s) = subject {
        s.validate_target(true).map_err(RegistryError::Config)?;
        if !s.name.is_empty() || !s.is_default_context() {
            path.push(s.qualified());
        }
    }
    Ok(path)
}

fn as_refs(v: &[String]) -> Vec<&str> {
    v.iter().map(String::as_str).collect()
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    // A poisoned cache is still a valid cache.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// URL without user info or query, for messages.
fn redact(url: &Url) -> String {
    let mut u = url.clone();
    let _ = u.set_username("");
    let _ = u.set_password(None);
    u.set_query(None);
    u.set_fragment(None);
    u.to_string().trim_end_matches('/').to_string()
}

/// A transport error's text without the request URL (reqwest embeds it, user
/// info and query included).
fn request_chain(e: reqwest::Error) -> String {
    error_chain(&e.without_url())
}

/// Display a configured endpoint without user info, query or fragment. Do not
/// attempt to guess where credentials end in malformed URLs.
pub fn redact_url_text(s: &str) -> String {
    let t = s.trim();
    if t.is_empty() {
        return String::new();
    }
    let Ok(url) = Url::parse(t) else {
        return "[invalid URL]".into();
    };
    if !matches!(url.scheme(), "http" | "https") || url.path().contains('@') {
        return "[redacted URL]".into();
    }
    redact(&url)
}

/// Redact each registry base URL using the same delimiter as RegistryConfig.
pub fn redact_url_list(s: &str) -> String {
    s.split(',')
        .map(redact_url_text)
        .collect::<Vec<_>>()
        .join(", ")
}

/// Error with its sources ("error sending request: connection refused").
fn error_chain(e: &(dyn std::error::Error + 'static)) -> String {
    let mut s = e.to_string();
    let mut cur = e.source();
    while let Some(c) = cur {
        let m = c.to_string();
        if !s.contains(&m) {
            s.push_str(": ");
            s.push_str(&m);
        }
        cur = c.source();
    }
    s
}

/// Percent-encodes everything but unreserved characters (RFC 3986).
fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    thread_local! {
        // One synchronous check on this test's thread, after matching a live owner.
        pub(super) static DURING_OWNER_CHECK: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    }

    #[tokio::test]
    async fn a_concurrent_numeric_disclosure_cannot_certify_an_owner_only_guid() {
        use crate::{DecodeAs, Decoder, DecoderOptions, Encoder, EncoderOptions, SchemaSelector};
        use kaf_testkit::registry::{route, serve};
        use serde_json::json;

        for during_encode in [true, false] {
            let owner = Uuid::from_u128(1);
            let numeric = Uuid::from_u128(2);
            let server = serve(vec![
                route("GET", "/schemas/ids/7", 200, r#"{"schema":"\"int\""}"#),
                route(
                    "GET",
                    "/subjects/v/versions/1",
                    200,
                    &json!({"subject":"v", "version":1, "id":7, "guid":owner.to_string(),
                        "schema":r#""int""#})
                    .to_string(),
                ),
                route("DELETE", "/subjects/v/versions/1", 200, "1"),
                route(
                    "GET",
                    &format!("/schemas/guids/{numeric}"),
                    200,
                    r#"{"schema":"\"string\""}"#,
                ),
            ])
            .await;
            let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
            // Two cold reads of ID 7. The second completes during codec reuse.
            let pending = reg.numeric_read(".", 7).unwrap();
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let writer = enc
                .resolve("t", &SchemaSelector::Id(7), false, None)
                .await
                .unwrap();
            let encode = || enc.encode(&writer, &json!(5));
            let frame = encode().unwrap().bytes;
            let dec = Decoder::new(
                Some(reg.clone()),
                DecoderOptions {
                    value: DecodeAs::Avro,
                    resolve_subjects: false,
                    ..Default::default()
                },
            )
            .unwrap();
            dec.prepare::<&str, &[u8]>(&[], &frame, false).await;
            let decode = || dec.decode_prepared::<&str, &[u8]>("t", &[], &frame, false);
            assert_eq!(decode().unwrap().unwrap().value, json!(5));
            let subject = Subject::new("v");
            reg.version(&subject, Version::Number(1), false)
                .await
                .unwrap();
            let client = reg.clone();
            DURING_OWNER_CHECK.set(Some(Box::new(move || {
                let late = serde_json::from_value(
                    json!({"schema":r#""int""#, "guid":numeric.to_string()}),
                )
                .unwrap();
                client.publish_numeric(&pending, late, || {}).unwrap();
            })));
            if during_encode {
                assert_eq!(encode().unwrap().bytes, frame);
            } else {
                assert_eq!(decode().unwrap().unwrap().value, json!(5));
            }
            assert!(DURING_OWNER_CHECK.take().is_none());
            // Both GUIDs are now visible. Withdrawal restores the same proofs.
            assert!(encode().unwrap_err().to_string().contains("schema GUID"));
            assert!(decode().unwrap_err().to_string().contains("schema GUID"));
            reg.delete_version(&subject, Version::Number(1), false)
                .await
                .unwrap();
            assert_eq!(encode().unwrap().bytes, frame);
            assert_eq!(decode().unwrap().unwrap().value, json!(5));

            // A stuck binding to the provisional GUID would keep checking its
            // global writer instead of this contradictory numeric GUID reply.
            reg.schema_by_guid(numeric).await.unwrap();
            assert!(encode().unwrap_err().to_string().contains("schema GUID"));
            assert!(decode().unwrap_err().to_string().contains("schema GUID"));
            assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 1);
        }
    }

    #[test]
    fn numeric_publication_excludes_cached_dependency_checks() {
        let client = RegistryClient::new(RegistryConfig::new("http://registry:8081")).unwrap();
        let pin = ("leaf".to_owned(), 1);
        let evidence = Protection::observed(Some("."), SchemaType::Json, "{}", &[], None, None);
        lock(&client.protected_inputs).observe_local(
            ".",
            8,
            Some("01010101-0101-0101-0101-010101010101"),
            Some(pin.clone()),
            evidence,
        );
        let deps = MaskDependencies {
            pins: vec![pin],
            ..Default::default()
        };
        let agrees = || lock(&client.protected_inputs).dependencies_agree(&deps, None);
        assert!(agrees());
        let numeric = serde_json::from_str(
            r#"{"schemaType":"JSON","schema":"{}","guid":"02020202-0202-0202-0202-020202020202"}"#,
        )
        .unwrap();
        let mut checked = false;
        client
            .publish_numeric(&client.numeric_read(".", 8).unwrap(), numeric, || {
                // Exactly between generation invalidation and insertion, a mask
                // check must not be able to cache the old GUID for this generation.
                assert!(matches!(
                    client.protected_inputs.try_lock(),
                    Err(std::sync::TryLockError::WouldBlock)
                ));
                checked = true;
            })
            .unwrap();
        assert!(checked);
        assert!(!agrees());
    }

    #[test]
    fn retries_must_fit_the_deadline() {
        let d = Duration::from_secs(30);
        let wait = backoff_wait(0, Some(10));
        assert_eq!(wait, Duration::from_secs(10));
        assert!(retry_fits(Duration::from_secs(10), wait, d));
        assert!(!retry_fits(Duration::from_secs(20), wait, d));
        assert!(!retry_fits(
            Duration::ZERO,
            backoff_wait(0, Some(30)),
            Duration::from_secs(5)
        ));
        assert_eq!(backoff_wait(9, None), Duration::from_millis(12_800));
    }

    #[test]
    fn config_urls_and_validation() {
        let c = RegistryConfig::new("http://a:8081, http://b:8081/");
        assert_eq!(c.urls, ["http://a:8081", "http://b:8081/"]);
        let client = RegistryClient::new(c).unwrap();
        assert_eq!(client.url(), "http://a:8081");
        assert!(RegistryClient::new(RegistryConfig::new("")).is_err());
        assert!(RegistryClient::new(RegistryConfig::new("ftp://x")).is_err());
        assert!(RegistryClient::new(RegistryConfig::new("not a url")).is_err());
    }

    #[test]
    fn redacts_credentials() {
        let u = Url::parse("https://user:secret@sr.example.com/base?x=1").unwrap();
        assert_eq!(redact(&u), "https://sr.example.com/base");
        let auth = RegistryAuth::Basic {
            username: "u".into(),
            password: "secret".into(),
        };
        assert!(!format!("{auth:?}").contains("secret"));
    }

    #[test]
    fn redacts_url_text_and_lists() {
        assert_eq!(
            redact_url_text("https://u:p@w0rd@sr:8081/x?api_key=k#f"),
            "https://sr:8081/x"
        );
        assert_eq!(redact_url_text("https://u:p#q@sr:99999"), "[invalid URL]");
        assert_eq!(
            redact_url_list("http://a:pw@h1:1/x?k=v, https://b:s%2C3@h2"),
            "http://h1:1/x, https://h2"
        );
    }

    #[test]
    fn invalid_url_errors_do_not_quote_credentials() {
        for u in [
            "https://user:hunter2@sr:notaport",
            "ftp://user:hunter2@sr",
            "http://user:hunter2@",
        ] {
            let e = RegistryClient::new(RegistryConfig::new(u)).err().unwrap();
            assert!(!e.to_string().contains("hunter2"), "{e}");
        }
        let dbg = format!(
            "{:?}",
            RegistryConfig::new("https://user:hunter2@sr/?k=tok")
        );
        assert!(!dbg.contains("hunter2") && !dbg.contains("tok"), "{dbg}");
    }

    /// A local port nothing listens on: connecting fails for real.
    fn refused_port() -> u16 {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    }

    /// The registry request itself fails (no OAuth): the Transport error and
    /// the retry notices must show neither user info nor the query of the base URL.
    #[tokio::test]
    async fn transport_errors_do_not_leak_registry_urls() {
        let port = refused_port();
        let notices = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink = notices.clone();
        let mut c = RegistryConfig::new(&format!(
            "http://user:hunter2@127.0.0.1:{port}/?k=hidden-query"
        ));
        c.retries = 1;
        c.on_retry = Some(RetryNotice(Arc::new(move |m| {
            lock(&sink).push(m.to_string());
        })));
        let client = RegistryClient::new(c).unwrap();
        let err = client.subjects(None, false).await.unwrap_err();
        assert!(matches!(err, RegistryError::Transport { .. }), "{err:?}");
        let mut all = vec![err.to_string()];
        all.extend(lock(&notices).iter().cloned());
        assert!(all.len() > 1, "expected a retry notice: {all:?}");
        for text in all {
            for leak in ["hunter2", "hidden-query", "user:"] {
                assert!(!text.contains(leak), "{leak} leaked: {text}");
            }
            assert!(text.contains("127.0.0.1"), "{text}");
        }
    }

    /// The token endpoint fails first: the OAuth error must not leak its URL's
    /// user info or query either.
    #[tokio::test]
    async fn oauth_errors_do_not_leak_token_urls() {
        let port = refused_port();
        let mut c = RegistryConfig::new("http://user:hunter2@127.0.0.1:1/?k=hidden-query");
        c.retries = 0;
        c.auth = RegistryAuth::OAuth(OAuthConfig {
            token_url: format!("http://cid:hunter3@127.0.0.1:{port}/token?s=hidden-query-2"),
            client_id: "id".into(),
            client_secret: "s".into(),
            scope: None,
            logical_cluster: None,
            identity_pool: None,
        });
        let client = RegistryClient::new(c).unwrap();
        let err = client.subjects(None, false).await.unwrap_err();
        assert!(matches!(err, RegistryError::OAuth { .. }), "{err:?}");
        let e = err.to_string();
        for leak in ["hunter2", "hunter3", "hidden-query"] {
            assert!(!e.contains(leak), "{leak} leaked: {e}");
        }
    }

    #[test]
    fn paths() {
        assert_eq!(
            context_path(".", &["schemas", "ids", "1"]),
            ["schemas", "ids", "1"]
        );
        assert_eq!(
            context_path(".c", &["schemas", "ids", "1"]),
            ["contexts", ".c", "schemas", "ids", "1"]
        );
        assert_eq!(config_path("config", None).unwrap(), ["config"]);
        assert_eq!(
            config_path("config", Some(&Subject::new("s"))).unwrap(),
            ["config", "s"]
        );
        assert_eq!(
            config_path("config", Some(&Subject::context_root("c"))).unwrap(),
            ["config", ":.c:"]
        );
        assert_eq!(
            config_path("mode", Some(&Subject::context_root("."))).unwrap(),
            ["mode"]
        );
    }

    #[test]
    fn api_errors_keep_codes_and_hint() {
        let e = api_error(
            &Method::GET,
            StatusCode::NOT_FOUND,
            br#"{"error_code":40401,"message":"Subject 'x' not found."}"#,
            "u".into(),
        );
        assert_eq!(e.error_code(), Some(40401));
        assert!(e.is_not_found());
        assert_eq!(
            e.to_string(),
            "schema registry: subject not found (HTTP 404, error 40401)"
        );
        for code in [40401, 40405, 40901, 42201] {
            let body = format!(r#"{{"error_code":{code},"message":"secret"}}"#);
            let e = api_error(
                &Method::GET,
                StatusCode::FORBIDDEN,
                body.as_bytes(),
                "u".into(),
            );
            assert_eq!(
                e.to_string(),
                format!(
                    "schema registry: Forbidden (HTTP 403, error {code}); the credentials are valid but lack permission for this operation"
                )
            );
        }
        let auth = api_error(&Method::GET, StatusCode::UNAUTHORIZED, b"", "u".into());
        assert!(auth.is_auth());
        assert!(
            auth.to_string().contains("schema-registry-credentials"),
            "{auth}"
        );
    }
}
