//! Schema Registry checks (RFC 0005): network reachability (DNS, TCP, TLS),
//! then the registry API through `kaf-codec`'s client, exactly as `kaf schema`
//! and record decoding use it.

use std::net::SocketAddr;

use kaf_codec::registry::{
    RegistryAuth, RegistryClient, RegistryConfig, RegistryError, RegistryProxy,
};
use kaf_core::client::{ProxySpec, SecurityProtocol, TlsSpec};
use uuid::Uuid;

use super::{Ctx, Runner, connect_any, tls_step};
use crate::hints::{self, TlsFailure};
use crate::report::{Check, Pending, RegistryInfo, Status, Step, StepData};
use crate::target::Target;
use crate::tls::TlsSetup;

/// Error code of "unknown GUID" (the endpoint exists).
const GUID_NOT_FOUND: i64 = 40403;

impl Runner<'_> {
    /// Runs the registry checks if the cluster has a registry configured.
    /// `proxy` is the started `via` tunnel, if any: raw network checks need
    /// direct sockets and are skipped then, the API check goes through it.
    pub(super) async fn registry(&mut self, ctx: &Ctx, proxy: Option<ProxySpec>) {
        if !self.opts.registry {
            return;
        }
        let mut cfg = match &ctx.registry {
            None => return,
            Some(Ok(cfg)) => cfg.clone(),
            Some(Err(e)) => {
                let p = self.begin(Check::Registry, None);
                self.record(p.fail(e.clone()).hint(
                    "Fix schema-registry-url, schema-registry-credentials and schema-registry.* in the cluster config.",
                ));
                return;
            }
        };
        cfg.timeout = self.opts.timeout;
        // Fail fast: doctor is about the first error, not about resilience.
        cfg.retries = 0;
        let url = cfg.urls.first().cloned().unwrap_or_default();

        if let Some(p) = proxy {
            let step = self.begin(Check::RegistryNet, None).skip(format!(
                "{} through the tunnel (raw checks skipped)",
                display_url(&url)
            ));
            self.record(step);
            cfg.proxy = Some(RegistryProxy {
                address: p.address,
                credentials: p.credentials,
            });
        } else if !self.registry_net(&cfg, &url).await {
            return;
        }
        self.registry_api(cfg, &url).await;
    }

    /// DNS, TCP and (for https) TLS to the first registry URL. Returns false
    /// on failure.
    async fn registry_net(&mut self, cfg: &RegistryConfig, url: &str) -> bool {
        let p = self.begin(Check::RegistryNet, None);
        let timeout = self.opts.timeout;
        let Some((https, target)) = parse_url(url) else {
            self.record(
                p.fail(format!(
                    "invalid schema registry URL {:?}",
                    display_url(url)
                ))
                .hint("schema-registry-url is http(s)://HOST[:PORT], e.g. http://localhost:8081."),
            );
            return false;
        };
        let name = target.raw.clone();
        let addrs: Vec<SocketAddr> = if let Some(ip) = target.ip() {
            vec![SocketAddr::new(ip, target.port)]
        } else {
            match tokio::time::timeout(
                timeout,
                tokio::net::lookup_host((target.host.as_str(), target.port)),
            )
            .await
            {
                Ok(Ok(a)) => a.collect(),
                Ok(Err(e)) => {
                    self.record(
                        p.fail(format!("cannot resolve {}: {e}", target.host))
                            .hint(hints::for_registry(&hints::dns(&target.host, None))),
                    );
                    return false;
                }
                Err(_) => {
                    self.record(
                        p.fail(format!("no DNS answer within {}s", timeout.as_secs()))
                            .hint(hints::for_registry(&hints::dns(&target.host, None))),
                    );
                    return false;
                }
            }
        };
        let (tcp, addr, _) = match connect_any(&addrs, timeout).await {
            Ok(c) => c,
            Err(failures) => {
                let Some((addr, kind, msg)) = failures.first() else {
                    self.record(p.fail(format!("{name} resolves to no addresses")));
                    return false;
                };
                self.record(
                    p.fail(format!("{addr}: {msg}"))
                        .hint(hints::for_registry(&hints::tcp(*kind, &target, None))),
                );
                return false;
            }
        };
        if !https {
            self.record(p.ok(format!("{name} → {addr} · plain HTTP")));
            return true;
        }
        let spec = TlsSpec {
            ca_file: cfg.tls.ca_file.as_ref().map(|f| f.display().to_string()),
            client_cert_file: cfg.tls.cert_file.as_ref().map(|f| f.display().to_string()),
            client_key_file: cfg.tls.key_file.as_ref().map(|f| f.display().to_string()),
            ca_pem: cfg.tls.ca_pem.clone(),
            insecure: cfg.tls.insecure,
            ..Default::default()
        };
        // Trust roots as the registry client builds them: OS roots plus the CAs.
        let setup = match TlsSetup::load_registry(&spec) {
            Ok(s) => s,
            Err(e) => {
                self.record(p.fail(e).hint(
                    "Point schema-registry.tls.cafile, clientfile and clientkeyfile at readable PEM files.",
                ));
                return false;
            }
        };
        match setup.handshake(tcp, &target.host, timeout).await {
            Ok(hs) => {
                let mut step = tls_step(p, &hs, setup.insecure, SecurityProtocol::Ssl);
                step.summary = format!("{name} → {addr} · {}", step.summary);
                if let Some(f) = &hs.failure {
                    step.hint = Some(hints::for_registry(&hints::tls(f, SecurityProtocol::Ssl)));
                }
                self.record(step) != Status::Fail
            }
            Err(f) => {
                // A server that answers a ClientHello with anything but TLS
                // (or hangs up) is most likely plain HTTP.
                let (summary, f) = match f {
                    TlsFailure::Closed => (
                        "the port does not speak TLS (plain HTTP?)".to_string(),
                        TlsFailure::PlaintextPort,
                    ),
                    f => (super::tls_summary(&f), f),
                };
                self.record(
                    p.fail(format!("{name} → {addr} · TLS: {summary}"))
                        .hint(hints::for_registry(&hints::tls(&f, SecurityProtocol::Ssl))),
                );
                false
            }
        }
    }

    async fn registry_api(&mut self, cfg: RegistryConfig, url: &str) {
        let url = &display_url(url);
        let p = self.begin(Check::Registry, None);
        let auth = match &cfg.auth {
            RegistryAuth::None => "none".to_string(),
            RegistryAuth::Basic { username, .. } => format!("basic ({username})"),
            RegistryAuth::Bearer { .. } => "bearer token".to_string(),
            RegistryAuth::OAuth(o) => format!("OAuth client credentials ({})", o.client_id),
            RegistryAuth::BearerSource(_) => "the provider's bearer token".to_string(),
        };
        let auth_configured = !matches!(cfg.auth, RegistryAuth::None);
        let context = cfg.context.clone();
        let client =
            match RegistryClient::new(cfg) {
                Ok(c) => c,
                Err(e) => {
                    self.record(p.fail(e.to_string()).hint(
                        "Fix schema-registry-url and schema-registry.* in the cluster config.",
                    ));
                    return;
                }
            };
        let fail = |p: Pending, e: &RegistryError| {
            let f = hints::classify_registry(e, auth_configured, url);
            p.fail(e.to_string()).hint(hints::registry(f, url))
        };

        // The cheapest authenticated request: the global mode. Registries
        // without /mode still answer /schemas/types.
        let mut types = Vec::new();
        let mode = match client.mode(None, true).await {
            Ok(m) => Some(m),
            Err(e) if e.is_not_found() => match client.schema_types().await {
                Ok(t) => {
                    types = t;
                    None
                }
                Err(e) => {
                    self.record(fail(p, &e));
                    return;
                }
            },
            Err(e) => {
                self.record(fail(p, &e));
                return;
            }
        };
        if types.is_empty() {
            types = client.schema_types().await.unwrap_or_default();
        }

        let mut details = Vec::new();
        let mut warn: Option<String> = None;
        let subjects = match client.subjects(None, false).await {
            Ok(s) => Some(s.len()),
            Err(e) => {
                details.push(format!("cannot list subjects: {e}"));
                warn = Some(hints::registry(
                    hints::classify_registry(&e, auth_configured, url),
                    url,
                ));
                None
            }
        };
        // A missing endpoint (404: no context support) is not a failed request
        // (permissions, 5xx, timeout): only the former means "no contexts".
        let mut contexts_failed = false;
        let contexts = match client.contexts().await {
            Ok(c) => Some(c),
            Err(e) if e.is_not_found() => None,
            Err(e) => {
                contexts_failed = true;
                details.push(format!("cannot list contexts: {e}"));
                None
            }
        };
        let guid_support = match client.schema_by_guid(Uuid::nil()).await {
            Ok(_) => Some(true),
            Err(RegistryError::GuidUnsupported { .. }) => Some(false),
            Err(RegistryError::Api {
                status: 404,
                code: Some(GUID_NOT_FOUND),
                ..
            }) => Some(true),
            Err(_) => None,
        };

        let mut summary = vec![display_url(url)];
        if let Some(m) = &mode {
            summary.push(format!("mode {m}"));
        }
        if let Some(n) = subjects {
            summary.push(format!("{n} subject{}", if n == 1 { "" } else { "s" }));
        }
        summary.push(format!("auth {auth}"));
        match guid_support {
            Some(true) => summary.push("GUIDs supported".into()),
            Some(false) => summary.push("no GUID support".into()),
            None => {}
        }
        if guid_support == Some(false) {
            details.push(
                "GUID schema IDs (RFC 0005) need Confluent Platform 8+ or Confluent Cloud; \
                 records using them cannot be decoded against this registry"
                    .into(),
            );
        }
        if !types.is_empty() {
            details.push(format!("schema types: {}", types.join(", ")));
        }
        if let Some(c) = &contexts {
            details.push(format!(
                "contexts: {}",
                crate::run::abbreviate(&c.iter().map(String::as_str).collect::<Vec<_>>(), 6)
            ));
            let wanted = client.context();
            if wanted != kaf_codec::subject::DEFAULT_CONTEXT && !c.iter().any(|x| x == wanted) {
                warn.get_or_insert(format!(
                    "The configured context {wanted:?} does not exist in this registry; schema \
                     lookups will fall back to the default context. Contexts: {}.",
                    c.join(", ")
                ));
                details.push(format!("configured context {wanted:?} not found"));
            }
        } else if context != kaf_codec::subject::DEFAULT_CONTEXT && !contexts_failed {
            warn.get_or_insert(format!(
                "schema-registry.context is {context:?} but this registry has no contexts (it is not a Confluent-compatible registry with context support)."
            ));
        }

        let info = RegistryInfo {
            url: client.url(),
            mode,
            subjects,
            contexts,
            context,
            guid_support,
            schema_types: types,
            auth,
        };
        let mut step: Step = match warn {
            Some(hint) => p.warn(summary.join(" · ")).hint(hint),
            None => p.ok(summary.join(" · ")),
        };
        for d in details {
            step = step.detail(d);
        }
        self.record(step.data(StepData::Registry(info)));
    }
}

/// `(is_https, host:port)` of a registry URL, ignoring credentials and path.
fn parse_url(url: &str) -> Option<(bool, Target)> {
    let (scheme, rest) = url.split_once("://")?;
    let https = match scheme.to_ascii_lowercase().as_str() {
        "https" => true,
        "http" => false,
        _ => return None,
    };
    let authority = rest.split(['/', '?', '#']).next()?;
    let authority = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    let default = if https { 443 } else { 80 };
    let mut target = Target::parse(authority).ok()?;
    if target.port_assumed {
        target.port = default;
        target.port_assumed = false;
        target.raw = format!("{}:{default}", target.host);
    }
    Some((https, target))
}

/// The URL without credentials or query, for display.
fn display_url(url: &str) -> String {
    kaf_codec::registry::redact_url_text(url)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_registry_urls() {
        let (https, t) = parse_url("http://localhost:8081").unwrap();
        assert!(!https);
        assert_eq!((t.host.as_str(), t.port), ("localhost", 8081));
        let (https, t) = parse_url("https://user:pw@psrc-x.confluent.cloud/some/path").unwrap();
        assert!(https);
        assert_eq!(
            (t.host.as_str(), t.port, t.raw.as_str()),
            ("psrc-x.confluent.cloud", 443, "psrc-x.confluent.cloud:443")
        );
        let (_, t) = parse_url("http://[::1]:8081/").unwrap();
        assert_eq!((t.host.as_str(), t.port), ("::1", 8081));
        assert!(parse_url("ftp://x").is_none());
        assert!(parse_url("localhost:8081").is_none());
    }

    #[test]
    fn display_hides_credentials() {
        assert_eq!(
            display_url("https://key:secret@sr.example.com:8081/ctx"),
            "https://sr.example.com:8081/ctx"
        );
        assert_eq!(display_url("http://sr:8081"), "http://sr:8081");
        assert_eq!(
            display_url("https://k:s@sr.example.com/ctx?api_key=zz#f"),
            "https://sr.example.com/ctx"
        );
    }
}
