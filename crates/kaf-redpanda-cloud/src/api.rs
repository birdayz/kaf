//! The REST gateway of the Control and Data Plane APIs: JSON over HTTP with a
//! bearer token.

use std::collections::HashSet;

use reqwest::Method;
use serde::de::DeserializeOwned;

use crate::wire::{
    ListClustersResponse, ListResourceGroupsResponse, ListServerlessClustersResponse,
};
use crate::{
    CloudTokens, Cluster, Discovered, Discovery, Error, Organization, ResourceGroup,
    ServerlessCluster, Token,
};

pub(crate) const CURRENT_ORGANIZATION: &str = "/v1/organizations/current";

/// The most `ListServerlessClusters` accepts.
pub(crate) const DEFAULT_PAGE_SIZE: i32 = 100;
pub(crate) const DEFAULT_MAX_PAGES: usize = 100;

#[derive(Debug)]
pub(crate) enum CallError {
    Transport(String),
    Status {
        status: u16,
        code: String,
        message: String,
    },
    Decode(String),
}

const MAX_MESSAGE: usize = 300;

/// `(code, message)` of a gateway (`{code, message}`, the code a name or a number)
/// or OAuth (`{error, error_description}`) error body, else the start of the text.
/// Every value in `secrets` is replaced: a server may echo what it was sent.
pub(crate) fn error_body(body: &[u8], secrets: &[&str]) -> (String, String) {
    let v: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let field = |k: &str| match v.get(k) {
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(serde_json::Value::Number(n)) => n.to_string(),
        _ => String::new(),
    };
    let (code, message) = if v.is_object() {
        let code = [field("code"), field("error")]
            .into_iter()
            .find(|s| !s.is_empty())
            .unwrap_or_default();
        let message = [field("message"), field("error_description")]
            .into_iter()
            .find(|s| !s.is_empty())
            .unwrap_or_default();
        (code, message)
    } else {
        (
            String::new(),
            String::from_utf8_lossy(body).trim().to_string(),
        )
    };
    let scrub = |mut s: String| {
        for secret in secrets.iter().filter(|s| !s.is_empty()) {
            s = s.replace(secret, "***");
        }
        if s.chars().count() > MAX_MESSAGE {
            s = s.chars().take(MAX_MESSAGE).collect::<String>() + "…";
        }
        s
    };
    (scrub(code), scrub(message))
}

/// reqwest's `Display` is only the kind ("error sending request"); the cause
/// (DNS, refused, TLS, timeout) is in the source chain.
pub(crate) fn transport_detail(e: reqwest::Error) -> String {
    let e = e.without_url();
    let mut out = e.to_string();
    let mut source = std::error::Error::source(&e);
    while let Some(cause) = source {
        let msg = cause.to_string();
        if !out.contains(&msg) {
            out.push_str(": ");
            out.push_str(&msg);
        }
        source = cause.source();
    }
    out
}

/// Percent-encodes a path segment or query component (everything but RFC 3986
/// unreserved characters).
pub(crate) fn encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            b => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// One REST request. `path` is already percent-encoded; query values are encoded
/// when the URL is built, and empty ones are left out.
pub(crate) struct Request {
    method: Method,
    path: String,
    query: Vec<(String, String)>,
    body: Option<serde_json::Value>,
}

impl Request {
    pub(crate) fn new(method: Method, path: impl Into<String>) -> Request {
        Request {
            method,
            path: path.into(),
            query: Vec::new(),
            body: None,
        }
    }

    pub(crate) fn get(path: impl Into<String>) -> Request {
        Request::new(Method::GET, path)
    }

    pub(crate) fn query(mut self, key: &str, value: impl Into<String>) -> Request {
        let value = value.into();
        if !value.is_empty() {
            self.query.push((key.to_string(), value));
        }
        self
    }

    pub(crate) fn json(mut self, body: serde_json::Value) -> Request {
        self.body = Some(body);
        self
    }

    fn url(&self, base: &str) -> String {
        let mut url = format!("{}{}", base.trim_end_matches('/'), self.path);
        for (i, (k, v)) in self.query.iter().enumerate() {
            url.push(if i == 0 { '?' } else { '&' });
            url.push_str(&encode(k));
            url.push('=');
            url.push_str(&encode(v));
        }
        url
    }
}

pub(crate) async fn call<Resp: DeserializeOwned>(
    http: &reqwest::Client,
    base: &str,
    req: &Request,
    token: &Token,
    secrets: &[&str],
) -> Result<Resp, CallError> {
    let mut builder = http
        .request(req.method.clone(), req.url(base))
        .bearer_auth(token.expose())
        .header(reqwest::header::ACCEPT, "application/json");
    if let Some(body) = &req.body {
        builder = builder.json(body);
    }
    let resp = builder
        .send()
        .await
        .map_err(|e| CallError::Transport(transport_detail(e)))?;
    let status = resp.status().as_u16();
    let body = resp
        .bytes()
        .await
        .map_err(|e| CallError::Transport(transport_detail(e)))?;
    if (200..300).contains(&status) {
        let body: &[u8] = if body.iter().all(u8::is_ascii_whitespace) {
            b"{}"
        } else {
            &body
        };
        return serde_json::from_slice(body).map_err(|e| CallError::Decode(e.to_string()));
    }
    let mut scrub = vec![token.expose()];
    scrub.extend_from_slice(secrets);
    let (code, message) = error_body(&body, &scrub);
    Err(CallError::Status {
        status,
        code,
        message,
    })
}

/// Follows page tokens until the last page. A listing that needs more than
/// `max_pages` pages, or a server that repeats a token, fails rather than
/// returning a silently truncated result.
pub(crate) async fn paginate<T, Fut: Future<Output = Result<(Vec<T>, String), Error>>>(
    what: &str,
    max_pages: usize,
    mut page: impl FnMut(String) -> Fut,
) -> Result<Vec<T>, Error> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut page_token = String::new();
    for _ in 0..max_pages {
        let (items, next) = page(page_token).await?;
        out.extend(items);
        if next.is_empty() {
            return Ok(out);
        }
        if !seen.insert(next.clone()) {
            return Err(Error::PageLoop { what: what.into() });
        }
        page_token = next;
    }
    Err(Error::TooManyPages {
        what: what.into(),
        max_pages,
    })
}

/// One authenticated call. A 401 for a token that is still current gets one retry
/// with a fresh token (rpk may have logged in again, or the token was revoked).
/// The outer error is the token's, the inner one the call's.
pub(crate) async fn authed<Resp: DeserializeOwned>(
    tokens: &CloudTokens,
    base: &str,
    req: &Request,
    secrets: &[&str],
) -> Result<Result<Resp, CallError>, Error> {
    let token = tokens.token().await?;
    match call(tokens.http(), base, req, &token, secrets).await {
        Err(first @ CallError::Status { status: 401, .. }) => {
            tokens.invalidate(&token).await;
            let fresh = tokens.token().await?;
            if fresh.expose() == token.expose() {
                return Ok(Err(first));
            }
            Ok(call(tokens.http(), base, req, &fresh, secrets).await)
        }
        r => Ok(r),
    }
}

const READ_CLUSTERS_HINT: &str =
    "give the user or service account a role that can read clusters in this organization";

pub(crate) fn to_error(e: CallError, what: &str, hint: &str, forbidden_hint: &str) -> Error {
    let what = what.to_string();
    match e {
        CallError::Transport(detail) => Error::Unavailable { what, detail },
        CallError::Decode(reason) => Error::Decode { what, reason },
        CallError::Status {
            status,
            code,
            message,
        } => match status {
            401 => Error::Unauthenticated {
                message,
                hint: hint.to_string(),
            },
            403 => Error::PermissionDenied {
                what,
                message,
                hint: forbidden_hint.to_string(),
            },
            404 => Error::NotFound { what, message },
            429 | 502 | 503 | 504 => Error::Unavailable {
                what,
                detail: if message.is_empty() {
                    format!("HTTP {status}")
                } else {
                    format!("HTTP {status}: {message}")
                },
            },
            _ => Error::Api {
                what,
                status,
                code,
                message,
            },
        },
    }
}

/// A `Get*` body: the resource wrapped under `key` (snake or camel case), or the
/// bare resource. An empty answer is "not found".
fn unwrap_resource<T: DeserializeOwned>(
    v: serde_json::Value,
    key: &str,
    what: &str,
) -> Result<T, Error> {
    let camel = {
        let mut out = String::new();
        let mut up = false;
        for c in key.chars() {
            if c == '_' {
                up = true;
            } else if up {
                out.push(c.to_ascii_uppercase());
                up = false;
            } else {
                out.push(c);
            }
        }
        out
    };
    let inner = match v {
        serde_json::Value::Object(mut m) => match m.remove(key).or_else(|| m.remove(&camel)) {
            Some(inner) => Some(inner),
            None if m
                .get("id")
                .is_some_and(|id| id.as_str().is_some_and(|s| !s.is_empty())) =>
            {
                Some(serde_json::Value::Object(m))
            }
            None => None,
        },
        _ => None,
    };
    let inner = inner
        .filter(|i| i.as_object().is_some_and(|o| !o.is_empty()))
        .ok_or_else(|| Error::NotFound {
            what: what.to_string(),
            message: String::new(),
        })?;
    serde_json::from_value(inner).map_err(|e| Error::Decode {
        what: what.to_string(),
        reason: e.to_string(),
    })
}

/// Control Plane client for one org.
#[derive(Debug, Clone)]
pub struct ControlPlane {
    tokens: CloudTokens,
    page_size: i32,
    max_pages: usize,
}

impl ControlPlane {
    pub fn new(tokens: CloudTokens) -> ControlPlane {
        ControlPlane {
            tokens,
            page_size: DEFAULT_PAGE_SIZE,
            max_pages: DEFAULT_MAX_PAGES,
        }
    }

    /// A listing that needs more than `max_pages` pages fails rather than
    /// returning a silently truncated result.
    pub fn with_paging(mut self, page_size: i32, max_pages: usize) -> ControlPlane {
        self.page_size = page_size.max(1);
        self.max_pages = max_pages.max(1);
        self
    }

    pub fn tokens(&self) -> &CloudTokens {
        &self.tokens
    }

    async fn call<Resp: DeserializeOwned>(&self, req: Request, what: &str) -> Result<Resp, Error> {
        let base = &self.tokens.settings().endpoints.api_url;
        authed(&self.tokens, base, &req, &[])
            .await?
            .map_err(|e| to_error(e, what, &self.tokens.login_hint(), READ_CLUSTERS_HINT))
    }

    async fn paged<T, Resp: DeserializeOwned>(
        &self,
        path: &str,
        what: &str,
        take: impl Fn(Resp) -> (Vec<T>, String),
    ) -> Result<Vec<T>, Error> {
        paginate(what, self.max_pages, |page_token| {
            let take = &take;
            async move {
                let req = Request::get(path)
                    .query("page_size", self.page_size.to_string())
                    .query("page_token", page_token);
                Ok(take(self.call(req, what).await?))
            }
        })
        .await
    }

    /// The org of the current token, as checked by [`CloudTokens`].
    pub async fn current_organization(&self) -> Result<Organization, Error> {
        self.tokens.organization().await
    }

    pub async fn list_resource_groups(&self) -> Result<Vec<ResourceGroup>, Error> {
        self.paged(
            "/v1/resource-groups",
            "ListResourceGroups",
            |r: ListResourceGroupsResponse| (r.resource_groups, r.next_page_token),
        )
        .await
    }

    pub async fn list_clusters(&self) -> Result<Vec<Cluster>, Error> {
        self.paged("/v1/clusters", "ListClusters", |r: ListClustersResponse| {
            (r.clusters, r.next_page_token)
        })
        .await
    }

    pub async fn list_serverless_clusters(&self) -> Result<Vec<ServerlessCluster>, Error> {
        self.paged(
            "/v1/serverless/clusters",
            "ListServerlessClusters",
            |r: ListServerlessClustersResponse| (r.serverless_clusters, r.next_page_token),
        )
        .await
    }

    pub async fn get_cluster(&self, id: &str) -> Result<Cluster, Error> {
        let what = format!("cluster {id}");
        let req = Request::get(format!("/v1/clusters/{}", encode(id)));
        let v: serde_json::Value = self.call(req, &what).await?;
        unwrap_resource(v, "cluster", &what)
    }

    pub async fn get_serverless_cluster(&self, id: &str) -> Result<ServerlessCluster, Error> {
        let what = format!("serverless cluster {id}");
        let req = Request::get(format!("/v1/serverless/clusters/{}", encode(id)));
        let v: serde_json::Value = self.call(req, &what).await?;
        unwrap_resource(v, "serverless_cluster", &what)
    }

    /// Every cluster and serverless cluster of the org, as `[resource group, name]`
    /// paths, sorted by path.
    pub async fn discover(&self) -> Result<Discovery, Error> {
        let (groups, clusters, serverless) = tokio::try_join!(
            self.list_resource_groups(),
            self.list_clusters(),
            self.list_serverless_clusters()
        )?;
        let mut warnings = Vec::new();
        let mut group_name = |id: &str, cluster: &str| -> String {
            match groups.iter().find(|g| g.id == id) {
                Some(g) if !g.name.is_empty() => g.name.clone(),
                _ => {
                    warnings.push(format!(
                        "cluster {cluster} is in unknown resource group {id}; its path uses the ID"
                    ));
                    id.to_string()
                }
            }
        };
        let mut found: Vec<Discovered> = Vec::new();
        for c in &clusters {
            let rg = group_name(&c.resource_group_id, &c.name);
            found.push(Discovered::from_cluster(c, &rg));
        }
        for c in &serverless {
            let rg = group_name(&c.resource_group_id, &c.name);
            found.push(Discovered::from_serverless(c, &rg));
        }
        for d in &found {
            if d.listeners.is_empty() && d.state == crate::State::Ready {
                warnings.push(format!(
                    "cluster {} is ready but has no Kafka seed brokers",
                    d.path.join("/")
                ));
            }
        }
        found.sort_by(|a, b| a.path.cmp(&b.path).then_with(|| a.id.cmp(&b.id)));
        Ok(Discovery {
            clusters: found,
            warnings,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn path_segments_and_query_values_are_percent_encoded() {
        assert_eq!(
            encode("a b/c?d&e=f+g%é~-._"),
            "a%20b%2Fc%3Fd%26e%3Df%2Bg%25%C3%A9~-._"
        );
        let r = Request::get("/v1/x")
            .query("page_size", "5")
            .query("page_token", "")
            .query("filter.name", "a&b");
        assert_eq!(
            r.url("http://h:1/"),
            "http://h:1/v1/x?page_size=5&filter.name=a%26b"
        );
    }

    #[test]
    fn numeric_error_codes_are_kept() {
        let (code, msg) = error_body(br#"{"code":5,"message":"nope","details":[]}"#, &[]);
        assert_eq!((code.as_str(), msg.as_str()), ("5", "nope"));
    }

    #[test]
    fn error_bodies_are_parsed_and_scrubbed() {
        let (code, msg) = error_body(
            br#"{"code":"UNAUTHENTICATED","message":"bad token tok123"}"#,
            &["tok123"],
        );
        assert_eq!(
            (code.as_str(), msg.as_str()),
            ("UNAUTHENTICATED", "bad token ***")
        );
        let (code, msg) = error_body(
            br#"{"error":"access_denied","error_description":"Unauthorized"}"#,
            &[],
        );
        assert_eq!(
            (code.as_str(), msg.as_str()),
            ("access_denied", "Unauthorized")
        );
        let (code, msg) = error_body(b"  upstream connect error  ", &[""]);
        assert_eq!(
            (code.as_str(), msg.as_str()),
            ("", "upstream connect error")
        );
        let (_, msg) = error_body("x".repeat(1000).as_bytes(), &[]);
        assert_eq!(msg.chars().count(), MAX_MESSAGE + 1);
    }
}
