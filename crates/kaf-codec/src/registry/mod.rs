//! Schema Registry REST client (Confluent API; Redpanda, Karapace, Apicurio ccompat).
//!
//! Retries 429/5xx and connection errors with backoff, fails over between URLs,
//! caches immutable lookups (schemas by `(context, id)` and GUID, numbered subject
//! versions) for the lifetime of the client.

mod types;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use reqwest::{Method, StatusCode, Url};
use serde::de::DeserializeOwned;
use serde_json::Value;
use uuid::Uuid;

pub use types::*;

use crate::contract::Contract;
use crate::subject::{DEFAULT_CONTEXT, Subject, Version, normalize_context};
use crate::wire::SchemaId;

/// Default timeout of a single request. Short, so a stalled registry is
/// noticed (and retried) quickly; the overall bound is [`DEFAULT_DEADLINE`].
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default overall deadline of one operation, retries included (the global
/// `--timeout` default).
pub const DEFAULT_DEADLINE: Duration = Duration::from_secs(30);
/// Default number of retries for 429/5xx/connection errors.
pub const DEFAULT_RETRIES: u32 = 3;

const CONTENT_TYPE: &str = "application/vnd.schemaregistry.v1+json";
const ACCEPT: &str = "application/vnd.schemaregistry.v1+json, application/vnd.schemaregistry+json; q=0.9, application/json; q=0.5";
/// References deeper than this are treated as cycles.
const MAX_REFERENCE_DEPTH: usize = 32;
const MAX_REFERENCES: usize = 1024;
const MAX_REFERENCE_BYTES: usize = 8 * 1024 * 1024;

/// Count edges before expanding the DFS stack, and charge each document
/// before copying it. One subject version can have many import names.
#[derive(Default)]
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

    fn edges(&mut self, refs: &[Reference], context: &str) -> Result<(), RegistryError> {
        self.charge(refs.len(), 0)?;
        for r in refs {
            self.charge(0, context.len() + r.name.len() + r.subject.len())?;
        }
        Ok(())
    }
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
            _ => None,
        }
    }

    pub fn status(&self) -> Option<u16> {
        match self {
            RegistryError::Api { status, .. } => Some(*status),
            _ => None,
        }
    }

    /// True for 404s: unknown subject, version, schema or unset config.
    pub fn is_not_found(&self) -> bool {
        matches!(self, RegistryError::Api { status: 404, .. })
    }

    /// True for authentication/authorization failures.
    pub fn is_auth(&self) -> bool {
        matches!(
            self,
            RegistryError::Api {
                status: 401 | 403,
                ..
            }
        )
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
    response_bytes: usize,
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
    by_id: Mutex<HashMap<(String, i32), Arc<Schema>>>,
    by_guid: Mutex<HashMap<Uuid, Arc<Schema>>>,
    // Encoder selectors (including cached replay schemas) share a client.
    // Never forget protection found on a later key/value lookup.
    protected_inputs: Mutex<ProtectedInputs>,
    versions: Mutex<HashMap<(String, i32), CachedVersion>>,
}

#[derive(Default)]
struct ProtectedInputs {
    // A rejected reply can still supply evidence of encryption. Retain the
    // format for masked output without caching the untrusted writer itself.
    ids: HashMap<(String, i32), Option<SchemaType>>,
    guids: HashMap<Uuid, Option<SchemaType>>,
    aliases: HashMap<(String, i32), Uuid>,
    // Evidence that resolving this client's local ID reached default context.
    fallback: HashSet<i32>,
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
            context: normalize_context(&config.context),
            by_id: Mutex::default(),
            by_guid: Mutex::default(),
            protected_inputs: Mutex::default(),
            versions: Mutex::default(),
        })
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
        let id = id.map(|n| (context.to_owned(), n));
        if let (Some(key), Some(g)) = (&id, guid) {
            known.aliases.entry(key.clone()).or_insert(g);
        }
        let linked = id.as_ref().and_then(|k| known.aliases.get(k)).copied();
        // Two accepted GUIDs for one local ID indicate inconsistent registry
        // replies. Suppress details for both and for any future alias of the ID.
        let existing = [
            id.as_ref().and_then(|k| known.ids.get(k)),
            guid.and_then(|g| known.guids.get(&g)),
            linked.and_then(|g| known.guids.get(&g)),
        ];
        if enabled
            || matches!((linked, guid), (Some(a), Some(b)) if a != b)
            || existing.iter().any(Option::is_some)
        {
            let format = format.or_else(|| existing.into_iter().flatten().find_map(|f| *f));
            if let Some(key) = id {
                known.ids.insert(key, format);
            }
            for g in guid.into_iter().chain(linked) {
                known.guids.insert(g, format);
            }
            return true;
        }
        false
    }

    /// A failed decoder lookup may not have a resolved context. Never borrow
    /// protection from another context solely because an ID number matches.
    pub(crate) fn protected_format(
        &self,
        context: Option<&str>,
        id: SchemaId,
    ) -> Option<(String, SchemaType)> {
        let known = lock(&self.protected_inputs);
        let ctx = context.unwrap_or(&self.context);
        match id {
            SchemaId::Id(n) => {
                let cache = lock(&self.by_id);
                let find = |key| {
                    let linked = known.aliases.get(&key).and_then(|g| known.guids.get(g));
                    let format = known.ids.get(&key).or(linked)?;
                    let ty = format.or_else(|| cache.get(&key).map(|s| s.schema_type))?;
                    Some((key.0, ty))
                };
                let key = (ctx.to_owned(), n);
                let fallback =
                    context.is_none() && known.fallback.contains(&n) && !cache.contains_key(&key);
                find(key).or_else(|| {
                    if fallback {
                        find((DEFAULT_CONTEXT.into(), n))
                    } else {
                        None
                    }
                })
            }
            SchemaId::Guid(g) => {
                let ty = known
                    .guids
                    .get(&g)?
                    .or_else(|| lock(&self.by_guid).get(&g).map(|s| s.schema_type))?;
                Some((ctx.to_owned(), ty))
            }
        }
    }

    fn check_version(
        &self,
        subject: &Subject,
        version: Version,
        info: &SubjectVersionInfo,
    ) -> Result<(), RegistryError> {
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
        if Contract::enabled(info.rule_set.as_ref()) {
            self.protect(
                &subject.context,
                Some(info.id),
                None,
                true,
                Some(info.schema_type),
            );
        }
        Ok(())
    }

    // ---- subjects and versions ----

    /// Lists subjects. Without a context, the registry decides (Confluent lists
    /// all contexts, qualified); with one, only that context.
    pub async fn subjects(
        &self,
        context: Option<&str>,
        deleted: bool,
    ) -> Result<Vec<String>, RegistryError> {
        let q = flag("deleted", deleted);
        match context.map(normalize_context) {
            Some(ctx) => self.get(&["contexts", &ctx, "subjects"], &q).await,
            None => self.get(&["subjects"], &q).await,
        }
    }

    /// Version numbers of a subject.
    pub async fn versions(
        &self,
        subject: &Subject,
        deleted: bool,
    ) -> Result<Vec<i32>, RegistryError> {
        self.get(
            &["subjects", &subject.qualified(), "versions"],
            &flag("deleted", deleted),
        )
        .await
    }

    /// One version of a subject. Numbered versions are cached.
    pub async fn version(
        &self,
        subject: &Subject,
        version: Version,
        deleted: bool,
    ) -> Result<Arc<SubjectVersionInfo>, RegistryError> {
        self.fetch_version(subject, version, deleted, None).await
    }

    async fn fetch_version(
        &self,
        subject: &Subject,
        version: Version,
        deleted: bool,
        budget: Option<&mut ReferenceBudget>,
    ) -> Result<Arc<SubjectVersionInfo>, RegistryError> {
        let key = |v: i32| (subject.qualified(), v);
        if let Version::Number(n) = version
            && let Some(hit) = lock(&self.versions).get(&key(n))
        {
            if let Some(budget) = budget {
                budget.charge(0, hit.response_bytes)?;
            }
            return Ok(hit.info.clone());
        }
        let (info, response_bytes) = self
            .send_bounded::<SubjectVersionInfo>(
                Method::GET,
                &[
                    "subjects",
                    &subject.qualified(),
                    "versions",
                    &version.as_path(),
                ],
                &flag("deleted", deleted),
                None,
                budget,
            )
            .await?;
        self.check_version(subject, version, &info)?;
        let info = Arc::new(info);
        if !info.deleted {
            lock(&self.versions).insert(
                key(info.version),
                CachedVersion {
                    info: info.clone(),
                    response_bytes,
                },
            );
        }
        Ok(info)
    }

    /// Schema IDs referencing a subject version.
    pub async fn referenced_by(
        &self,
        subject: &Subject,
        version: Version,
    ) -> Result<Vec<i32>, RegistryError> {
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

    /// Schema by ID in `context` (IDs are only unique per context). Cached.
    pub async fn schema_by_id(&self, context: &str, id: i32) -> Result<Arc<Schema>, RegistryError> {
        if id <= 0 {
            return Err(RegistryError::Config(
                "expected a positive schema ID".into(),
            ));
        }
        let ctx = normalize_context(context);
        if let Some(hit) = lock(&self.by_id).get(&(ctx.clone(), id)) {
            return Ok(hit.clone());
        }
        let id_s = id.to_string();
        let path = context_path(&ctx, &["schemas", "ids", &id_s]);
        let schema: Schema = self.get(&path, &[]).await?;
        // Record protection on the requested identity, before checking any
        // claimed alias. Even a contradictory reply can protect a cached row.
        if Contract::enabled(schema.rule_set.as_ref()) {
            self.protect(&ctx, Some(id), None, true, Some(schema.schema_type));
        }
        if schema.id.is_some_and(|returned| returned != id) {
            return Err(self.invalid(
                &["schemas".into(), "ids".into(), id_s],
                "mismatched schema ID; check the registry context",
            ));
        }
        let schema = Arc::new(schema);
        lock(&self.by_id).insert((ctx, id), schema.clone());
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

    /// Use an explicit context (schema --context), falling back only on 404.
    pub async fn schema_by_id_in_context(
        &self,
        context: &str,
        id: i32,
    ) -> Result<(String, Arc<Schema>), RegistryError> {
        let ctx = normalize_context(context);
        match self.schema_by_id(&ctx, id).await {
            Ok(s) => Ok((ctx, s)),
            Err(e) if e.is_not_found() && ctx != DEFAULT_CONTEXT => {
                if ctx == self.context {
                    lock(&self.protected_inputs).fallback.insert(id);
                }
                let s = self.schema_by_id(DEFAULT_CONTEXT, id).await?;
                Ok((DEFAULT_CONTEXT.to_string(), s))
            }
            Err(e) => Err(e),
        }
    }

    /// Schema by GUID (Confluent Platform 8 / Cloud). Cached.
    pub async fn schema_by_guid(&self, guid: Uuid) -> Result<Arc<Schema>, RegistryError> {
        if let Some(hit) = lock(&self.by_guid).get(&guid) {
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
        if Contract::enabled(schema.rule_set.as_ref()) {
            self.protect(
                &self.context,
                None,
                Some(guid),
                true,
                Some(schema.schema_type),
            );
        }
        // A numeric ID from the global endpoint is not context-verified.
        if schema.id.is_some_and(|id| id <= 0) {
            return Err(self.invalid(
                &["schemas".into(), "guids".into(), g],
                "expected a positive schema ID; check the registry",
            ));
        }
        let mut schema = schema;
        if schema.guid.is_none() {
            schema.guid = Some(g);
        }
        let schema = Arc::new(schema);
        lock(&self.by_guid).insert(guid, schema.clone());
        Ok(schema)
    }

    /// Subject versions using schema `id`.
    pub async fn subjects_for_id(
        &self,
        context: &str,
        id: i32,
    ) -> Result<Vec<SubjectVersionRef>, RegistryError> {
        let ctx = normalize_context(context);
        let id_s = id.to_string();
        self.get(
            &context_path(&ctx, &["schemas", "ids", &id_s, "versions"]),
            &[],
        )
        .await
    }

    // ---- registration and compatibility ----

    /// Registers a schema under a subject (idempotent: an identical schema returns
    /// the existing ID).
    pub async fn register(
        &self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Registered, RegistryError> {
        let mut registered: Registered = self
            .send(
                Method::POST,
                &["subjects", &subject.qualified(), "versions"],
                &flag("normalize", normalize),
                Some(&schema.body()),
            )
            .await?;
        if registered.id <= 0
            || registered
                .subject
                .as_ref()
                .is_some_and(|s| *s != subject.qualified())
        {
            return Err(self.invalid(
                &["subjects".into(), subject.qualified(), "versions".into()],
                "unexpected registration subject or schema ID; check the registry context",
            ));
        }
        registered.version = registered.version.filter(|v| *v > 0);
        if Contract::enabled(registered.rule_set.as_ref())
            || Contract::enabled(schema.rule_set.as_ref())
        {
            self.protect(
                &subject.context,
                Some(registered.id),
                None,
                true,
                Some(registered.schema_type.unwrap_or(schema.schema_type)),
            );
        }
        Ok(registered)
    }

    /// Discover a version after registration. An ID-only registration is still
    /// successful even if a caller cannot recover its subject-local version.
    pub async fn registration_version(
        &self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
        registered: &Registered,
    ) -> Result<i32, RegistryError> {
        if let Some(version) = registered.version {
            return Ok(version);
        }
        let found = self.lookup(subject, schema, normalize).await?;
        if found.id != registered.id {
            return Err(self.invalid(&["subjects".into(), subject.qualified()],
                "lookup returned a different schema ID after registration; check the registered version"));
        }
        Ok(found.version)
    }

    /// Finds the version of `subject` that has exactly this schema.
    pub async fn lookup(
        &self,
        subject: &Subject,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<SubjectVersionInfo, RegistryError> {
        let found = self
            .send(
                Method::POST,
                &["subjects", &subject.qualified()],
                &flag("normalize", normalize),
                Some(&schema.body()),
            )
            .await?;
        self.check_version(subject, Version::Latest, &found)?;
        Ok(found)
    }

    /// Checks a schema against a subject version (verbose messages when supported).
    pub async fn check_compatibility(
        &self,
        subject: &Subject,
        version: Version,
        schema: &NewSchema,
        normalize: bool,
    ) -> Result<Compatibility, RegistryError> {
        let mut q = vec![("verbose", "true".to_string())];
        q.extend(flag("normalize", normalize));
        self.send(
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
        )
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
        let path = config_path("config", subject);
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
        let path = config_path("config", subject);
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
        let path = config_path("config", Some(subject));
        let _: Value = self
            .send(Method::DELETE, &as_refs(&path), &[], None)
            .await?;
        Ok(())
    }

    /// Mode (READWRITE, READONLY, IMPORT) of a subject or the context/global level.
    pub async fn mode(
        &self,
        subject: Option<&Subject>,
        inherit: bool,
    ) -> Result<String, RegistryError> {
        let path = config_path("mode", subject);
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
        let path = config_path("mode", subject);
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
        let path = config_path("mode", Some(subject));
        let _: Value = self
            .send(Method::DELETE, &as_refs(&path), &[], None)
            .await?;
        Ok(())
    }

    // ---- deletion ----

    /// Deletes all versions of a subject. Permanent deletion requires a prior soft
    /// delete (registry rule). Returns the deleted versions.
    pub async fn delete_subject(
        &self,
        subject: &Subject,
        permanent: bool,
    ) -> Result<Vec<i32>, RegistryError> {
        let r = self
            .send(
                Method::DELETE,
                &["subjects", &subject.qualified()],
                &flag("permanent", permanent),
                None,
            )
            .await;
        lock(&self.versions).retain(|(s, _), _| *s != subject.qualified());
        r
    }

    /// Deletes one version of a subject. Returns the deleted version number.
    pub async fn delete_version(
        &self,
        subject: &Subject,
        version: Version,
        permanent: bool,
    ) -> Result<i32, RegistryError> {
        let r = self
            .send(
                Method::DELETE,
                &[
                    "subjects",
                    &subject.qualified(),
                    "versions",
                    &version.as_path(),
                ],
                &flag("permanent", permanent),
                None,
            )
            .await;
        lock(&self.versions).retain(|(s, _), _| *s != subject.qualified());
        r
    }

    // ---- misc ----

    /// Schema contexts (`.` is the default context).
    pub async fn contexts(&self) -> Result<Vec<String>, RegistryError> {
        self.get(&["contexts"], &[]).await
    }

    /// Schema types the registry supports.
    pub async fn schema_types(&self) -> Result<Vec<String>, RegistryError> {
        self.get(&["schemas", "types"], &[]).await
    }

    /// Resolves references recursively, dependencies first, each subject version
    /// once. Keep distinct JSON reference names even when they identify
    /// the same subject version. Unqualified subjects use the given context.
    pub async fn resolve_references(
        &self,
        references: &[Reference],
        context: &str,
    ) -> Result<Vec<ResolvedReference>, RegistryError> {
        let mut out = Vec::new();
        let mut seen = HashMap::<_, Arc<SubjectVersionInfo>>::new();
        let mut bindings = HashSet::new();
        let mut budget = ReferenceBudget::default();
        budget.edges(references, context)?;
        // Iterative DFS with an explicit stack: (reference, depth, children_done).
        let mut stack: Vec<(Reference, String, usize, Option<Arc<SubjectVersionInfo>>)> =
            references
                .iter()
                .rev()
                .map(|r| (r.clone(), normalize_context(context), 0, None))
                .collect();
        while let Some((r, ctx, depth, fetched)) = stack.pop() {
            if depth > MAX_REFERENCE_DEPTH {
                return Err(RegistryError::ReferenceDepth(r.subject));
            }
            let subject = Subject::parse(&r.subject, Some(&ctx));
            let key = (subject.qualified(), r.version);
            match fetched.or_else(|| seen.get(&key).cloned()) {
                Some(info) => {
                    let alias = (info.schema_type == SchemaType::Json).then(|| r.name.clone());
                    if bindings.insert((key.clone(), alias)) {
                        // First use was charged as a complete HTTP response.
                        if seen.contains_key(&key) {
                            budget.charge(0, info.schema.len())?;
                        }
                        seen.insert(key, info.clone());
                        out.push(ResolvedReference {
                            name: r.name,
                            subject,
                            info,
                        });
                    }
                }
                None => {
                    let version = if r.version <= 0 {
                        Version::Latest
                    } else {
                        Version::Number(r.version)
                    };
                    let info = self
                        .fetch_version(&subject, version, false, Some(&mut budget))
                        .await?;
                    budget.edges(&info.references, &subject.context)?;
                    let children: Vec<Reference> = info.references.clone();
                    let sub_ctx = subject.context.clone();
                    stack.push((r, ctx, depth, Some(info)));
                    for c in children.into_iter().rev() {
                        stack.push((c, sub_ctx.clone(), depth + 1, None));
                    }
                }
            }
        }
        Ok(out)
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
        self.send_bounded(method, path, query, body, None)
            .await
            .map(|(value, _)| value)
    }

    async fn send_bounded<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &[&str],
        query: &[(&str, String)],
        body: Option<&Value>,
        budget: Option<&mut ReferenceBudget>,
    ) -> Result<(T, usize), RegistryError> {
        let mut attempt: u32 = 0;
        let mut token_refreshed = false;
        let started = std::time::Instant::now();
        loop {
            let remaining = self.deadline.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(RegistryError::Transport {
                    url: redact(&self.bases[0]),
                    message: format!("no answer within {}s", self.deadline.as_secs()),
                });
            }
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
                .timeout(self.timeout.min(remaining))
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
                RegistryAuth::OAuth(o) => {
                    let mut r = req.bearer_auth(self.oauth_token(o).await?);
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
            let can_retry = attempt < self.retries;
            match req.send().await {
                Err(e) => {
                    let wait = backoff_wait(attempt, None);
                    if can_retry
                        && (e.is_connect() || e.is_timeout() || e.is_request())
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
                Ok(resp) => {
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
                        token_refreshed = true;
                        *self.token.lock().await = None;
                        continue;
                    }
                    let wait = backoff_wait(attempt, retry_after);
                    if can_retry
                        && retryable(status)
                        && retry_fits(started.elapsed(), wait, self.deadline)
                    {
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
                    let transport = |e| RegistryError::Transport {
                        url: shown.clone(),
                        message: request_chain(e),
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
                    let mut budget = budget;
                    while let Some(chunk) = resp.chunk().await.map_err(transport)? {
                        if let Some(b) = &mut budget {
                            b.charge(0, chunk.len())?;
                        }
                        bytes.extend_from_slice(&chunk);
                    }
                    if status.is_success() {
                        return serde_json::from_slice(&bytes)
                            .map(|value| (value, bytes.len()))
                            .map_err(|e| RegistryError::InvalidResponse {
                                url: shown,
                                message: format!("{e}: {}", snippet(&bytes)),
                            });
                    }
                    return Err(api_error(status, &bytes, shown));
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

fn api_error(status: StatusCode, body: &[u8], url: String) -> RegistryError {
    let parsed: Option<Value> = serde_json::from_slice(body).ok();
    let code = parsed
        .as_ref()
        .and_then(|v| v.get("error_code"))
        .and_then(Value::as_i64);
    let message = parsed
        .as_ref()
        .and_then(|v| v.get("message"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| {
            let s = snippet(body);
            if s.is_empty() {
                status.canonical_reason().unwrap_or("error").to_string()
            } else {
                s
            }
        });
    RegistryError::Api {
        status: status.as_u16(),
        code,
        message,
        url,
    }
}

fn retryable(status: StatusCode) -> bool {
    status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error()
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
fn config_path(kind: &str, subject: Option<&Subject>) -> Vec<String> {
    match subject {
        Some(s) if !(s.name.is_empty() && s.is_default_context()) => {
            vec![kind.to_string(), s.qualified()]
        }
        _ => vec![kind.to_string()],
    }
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

fn snippet(bytes: &[u8]) -> String {
    let s = String::from_utf8_lossy(bytes);
    let s = s.trim();
    if s.chars().count() > 200 {
        format!("{}…", s.chars().take(200).collect::<String>())
    } else {
        s.to_string()
    }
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
        assert_eq!(config_path("config", None), ["config"]);
        assert_eq!(
            config_path("config", Some(&Subject::new("s"))),
            ["config", "s"]
        );
        assert_eq!(
            config_path("config", Some(&Subject::context_root("c"))),
            ["config", ":.c:"]
        );
        assert_eq!(
            config_path("mode", Some(&Subject::context_root("."))),
            ["mode"]
        );
    }

    #[test]
    fn api_errors_keep_codes_and_hint() {
        let e = api_error(
            StatusCode::NOT_FOUND,
            br#"{"error_code":40401,"message":"Subject 'x' not found."}"#,
            "u".into(),
        );
        assert_eq!(e.error_code(), Some(40401));
        assert!(e.is_not_found());
        assert_eq!(
            e.to_string(),
            "schema registry: Subject 'x' not found. (HTTP 404, error 40401)"
        );
        let auth = api_error(StatusCode::UNAUTHORIZED, b"", "u".into());
        assert!(auth.is_auth());
        assert!(
            auth.to_string().contains("schema-registry-credentials"),
            "{auth}"
        );
    }
}
