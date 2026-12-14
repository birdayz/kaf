//! Control Plane over the Connect protocol: unary JSON POSTs to
//! `{api}/{package}.{Service}/{Method}` with a bearer token.

use std::collections::HashSet;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::wire::{
    GetClusterResponse, GetServerlessClusterResponse, IdRequest, ListClustersResponse,
    ListResourceGroupsResponse, ListServerlessClustersResponse, PageRequest,
};
use crate::{
    CloudTokens, Cluster, Discovered, Discovery, Error, Organization, ResourceGroup,
    ServerlessCluster, Token,
};

pub(crate) const GET_CURRENT_ORGANIZATION: &str =
    "redpanda.api.iam.v1.OrganizationService/GetCurrentOrganization";
const LIST_RESOURCE_GROUPS: &str =
    "redpanda.api.controlplane.v1.ResourceGroupService/ListResourceGroups";
const LIST_CLUSTERS: &str = "redpanda.api.controlplane.v1.ClusterService/ListClusters";
const GET_CLUSTER: &str = "redpanda.api.controlplane.v1.ClusterService/GetCluster";
const LIST_SERVERLESS_CLUSTERS: &str =
    "redpanda.api.controlplane.v1.ServerlessClusterService/ListServerlessClusters";
const GET_SERVERLESS_CLUSTER: &str =
    "redpanda.api.controlplane.v1.ServerlessClusterService/GetServerlessCluster";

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

/// `(code, message)` of a Connect (`{code, message}`) or OAuth
/// (`{error, error_description}`) error body, else the start of the text.
/// Every value in `secrets` is replaced: a server may echo what it was sent.
pub(crate) fn error_body(body: &[u8], secrets: &[&str]) -> (String, String) {
    let v: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let field = |k: &str| v.get(k).and_then(|x| x.as_str()).unwrap_or_default();
    let (code, message) = if v.is_object() {
        let code = [field("code"), field("error")]
            .into_iter()
            .find(|s| !s.is_empty())
            .unwrap_or_default();
        let message = [field("message"), field("error_description")]
            .into_iter()
            .find(|s| !s.is_empty())
            .unwrap_or_default();
        (code.to_string(), message.to_string())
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

pub(crate) async fn call<Req: Serialize, Resp: DeserializeOwned>(
    http: &reqwest::Client,
    base: &str,
    method: &str,
    token: &Token,
    req: &Req,
    secrets: &[&str],
) -> Result<Resp, CallError> {
    let url = format!("{}/{method}", base.trim_end_matches('/'));
    let resp = http
        .post(&url)
        .bearer_auth(token.expose())
        .header("Connect-Protocol-Version", "1")
        .json(req)
        .send()
        .await
        .map_err(|e| CallError::Transport(transport_detail(e)))?;
    let status = resp.status().as_u16();
    let body = resp
        .bytes()
        .await
        .map_err(|e| CallError::Transport(transport_detail(e)))?;
    if (200..300).contains(&status) {
        return serde_json::from_slice(&body).map_err(|e| CallError::Decode(e.to_string()));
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
pub(crate) async fn authed<Req: Serialize, Resp: DeserializeOwned>(
    tokens: &CloudTokens,
    base: &str,
    method: &str,
    req: &Req,
    secrets: &[&str],
) -> Result<Result<Resp, CallError>, Error> {
    let token = tokens.token().await?;
    match call(tokens.http(), base, method, &token, req, secrets).await {
        Err(first @ CallError::Status { status: 401, .. }) => {
            tokens.invalidate(&token).await;
            let fresh = tokens.token().await?;
            if fresh.expose() == token.expose() {
                return Ok(Err(first));
            }
            Ok(call(tokens.http(), base, method, &fresh, req, secrets).await)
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

    async fn call<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        method: &str,
        what: &str,
        req: &Req,
    ) -> Result<Resp, Error> {
        let base = &self.tokens.settings().endpoints.api_url;
        authed(&self.tokens, base, method, req, &[])
            .await?
            .map_err(|e| to_error(e, what, &self.tokens.login_hint(), READ_CLUSTERS_HINT))
    }

    async fn paged<T, Resp: DeserializeOwned>(
        &self,
        method: &str,
        what: &str,
        take: impl Fn(Resp) -> (Vec<T>, String),
    ) -> Result<Vec<T>, Error> {
        paginate(what, self.max_pages, |page_token| {
            let take = &take;
            async move {
                let req = PageRequest {
                    page_size: self.page_size,
                    page_token: &page_token,
                };
                Ok(take(self.call(method, what, &req).await?))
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
            LIST_RESOURCE_GROUPS,
            "ListResourceGroups",
            |r: ListResourceGroupsResponse| (r.resource_groups, r.next_page_token),
        )
        .await
    }

    pub async fn list_clusters(&self) -> Result<Vec<Cluster>, Error> {
        self.paged(LIST_CLUSTERS, "ListClusters", |r: ListClustersResponse| {
            (r.clusters, r.next_page_token)
        })
        .await
    }

    pub async fn list_serverless_clusters(&self) -> Result<Vec<ServerlessCluster>, Error> {
        self.paged(
            LIST_SERVERLESS_CLUSTERS,
            "ListServerlessClusters",
            |r: ListServerlessClustersResponse| (r.serverless_clusters, r.next_page_token),
        )
        .await
    }

    pub async fn get_cluster(&self, id: &str) -> Result<Cluster, Error> {
        let what = format!("cluster {id}");
        let r: GetClusterResponse = self.call(GET_CLUSTER, &what, &IdRequest { id }).await?;
        r.cluster.ok_or_else(|| Error::NotFound {
            what,
            message: String::new(),
        })
    }

    pub async fn get_serverless_cluster(&self, id: &str) -> Result<ServerlessCluster, Error> {
        let what = format!("serverless cluster {id}");
        let r: GetServerlessClusterResponse = self
            .call(GET_SERVERLESS_CLUSTER, &what, &IdRequest { id })
            .await?;
        r.serverless_cluster.ok_or_else(|| Error::NotFound {
            what,
            message: String::new(),
        })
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
