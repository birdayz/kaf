//! The doctor's step sequence.

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kaf_codec::registry::RegistryConfig;
use kaf_core::client::{Client, ConnectSpec, Error as ClientError, SecurityProtocol};
use kaf_core::profile::Profile;
use kaf_core::provider;
use kaf_core::via::{self, Via};
use kafka_protocol::messages::{ApiVersionsRequest, MetadataRequest};
use kafka_protocol::protocol::StrBytes;
use tokio::net::TcpStream;
use tokio::task::JoinSet;

mod registry;

use crate::flavor::Admin;
use crate::hints::{self, ApiFailure, ListenerFailure, TcpFailure, TlsFailure};
use crate::report::{
    BrokerAddr, BrokerApis, Check, Flavor, ListenerCheck, MetadataInfo, Pending, Report, Settings,
    Status, Step, StepData, TlsSettings, millis, overall,
};
use crate::target::{Provider, Target};
use crate::tls::{EXPIRY_WARN_DAYS, TlsSetup};
use crate::wire::{Conn, Io, WireError};
use crate::{Observer, Options, flavor, sasl};

const UNSUPPORTED_VERSION: i16 = 35;

/// Runs every check against `profile` and returns the report. Stops after
/// the first failure that makes the following steps meaningless.
pub async fn diagnose(profile: &Profile, options: &Options, observer: &mut dyn Observer) -> Report {
    let started = Instant::now();
    let mut runner = Runner {
        opts: options,
        obs: observer,
        steps: Vec::new(),
        bootstrap_ok: false,
    };
    let spec = profile.connect_spec();
    runner.run(profile, spec.as_ref().ok()).await;
    let settings = settings(profile, spec.as_ref().ok());
    Report {
        kaf_version: env!("CARGO_PKG_VERSION").to_string(),
        settings,
        status: overall(&runner.steps, runner.bootstrap_ok),
        duration_ms: millis(started.elapsed()),
        steps: runner.steps,
        bootstrap_ok: runner.bootstrap_ok,
    }
}

fn settings(profile: &Profile, spec: Option<&ConnectSpec>) -> Settings {
    let c = &profile.cluster;
    let provider = c.provider.clone().or_else(|| {
        c.brokers
            .iter()
            .find_map(|b| Target::parse(b).ok())
            .and_then(|t| Provider::from_host(&t.host))
            .map(|p| p.name().to_string())
    });
    Settings {
        cluster: profile.display_name().to_string(),
        bootstrap: c.brokers.clone(),
        security_protocol: match spec {
            Some(s) => Some(s.security_protocol.to_string()),
            None => (!c.security_protocol.is_empty()).then(|| c.security_protocol.clone()),
        },
        sasl_mechanism: match spec {
            Some(s) => s.sasl.as_ref().map(|m| m.mechanism().to_string()),
            None => c.sasl.as_ref().map(|s| s.mechanism.clone()),
        },
        tls: spec.and_then(|s| s.tls.as_ref()).map(|t| TlsSettings {
            ca_file: t
                .ca_pem
                .is_some()
                .then(|| "(from a Kubernetes secret)".to_string())
                .or_else(|| t.ca_file.clone()),
            client_certificate: t.client_cert_file.is_some() || t.client_identity.is_some(),
            insecure: t.insecure,
        }),
        provider,
        via: profile.via().ok().flatten().map(|v| v.to_string()),
    }
}

struct Ctx {
    spec: ConnectSpec,
    /// The provider of an imported entry.
    source: Option<String>,
    /// Schema Registry settings (`None`: no registry configured; `Err`: invalid).
    registry: Option<Result<RegistryConfig, String>>,
    tls: Option<Arc<TlsSetup>>,
    provider: Option<Provider>,
    targets: Vec<Target>,
}

impl Ctx {
    fn protocol(&self) -> SecurityProtocol {
        self.spec.security_protocol
    }
}

/// A connection to a bootstrap server that passed every per-server check.
struct Session {
    conn: Conn,
    target: Target,
    addr: SocketAddr,
    apis: BrokerApis,
}

struct Runner<'a> {
    opts: &'a Options,
    obs: &'a mut dyn Observer,
    steps: Vec<Step>,
    bootstrap_ok: bool,
}

impl Runner<'_> {
    fn begin(&mut self, check: Check, target: Option<&str>) -> Pending {
        self.obs.started(check, target);
        Pending::new(check, target)
    }

    fn record(&mut self, step: Step) -> Status {
        self.obs.finished(&step);
        let status = step.status;
        self.steps.push(step);
        status
    }

    async fn run(&mut self, profile: &Profile, spec: Option<&ConnectSpec>) {
        let Some(mut ctx) = self.config(profile, spec) else {
            return;
        };
        self.provider(profile).await;
        if let Ok(Some(via)) = profile.via() {
            return self.run_tunneled(&mut ctx, &via).await;
        }
        if !self.opts.kafka {
            self.registry(&ctx, None).await;
            return;
        }
        let mut first: Option<Session> = None;
        for target in &ctx.targets {
            if let Some(s) = self.bootstrap(&ctx, target).await
                && first.is_none()
            {
                first = Some(s);
            }
        }
        let Some(mut session) = first else {
            return;
        };
        self.bootstrap_ok = true;
        let Some(meta) = self.metadata(&ctx, &mut session).await else {
            return;
        };
        drop(session.conn);
        if !self.advertised(&ctx, &session.target, &meta).await {
            return;
        }
        let Some(client) = self.client(&ctx).await else {
            return;
        };
        if self.opts.probes {
            self.probes(&ctx, &client).await;
        }
        self.registry(&ctx, None).await;
    }

    fn config(&mut self, profile: &Profile, spec: Option<&ConnectSpec>) -> Option<Ctx> {
        let p = self.begin(Check::Config, None);
        let spec = match spec {
            Some(s) => s.clone(),
            None => {
                let err = profile
                    .connect_spec()
                    .err()
                    .map_or_else(|| "invalid configuration".to_string(), |e| e.to_string());
                self.record(p.fail(err).hint(
                    "Fix the cluster in the config file (`kaf config view`), or pass -b HOST:PORT.",
                ));
                return None;
            }
        };
        let mut targets = Vec::new();
        for b in &spec.bootstrap {
            match Target::parse(b) {
                Ok(t) => targets.push(t),
                Err(e) => {
                    self.record(
                        p.fail(format!("invalid broker address {e}"))
                            .hint("Brokers are HOST:PORT, e.g. localhost:9092."),
                    );
                    return None;
                }
            }
        }
        let provider = profile
            .cluster
            .provider
            .as_deref()
            .and_then(Provider::from_config)
            .or_else(|| targets.iter().find_map(|t| Provider::from_host(&t.host)));

        let tls = if spec.security_protocol.uses_tls() {
            match TlsSetup::load(&spec.tls.clone().unwrap_or_default()) {
                Ok(t) => Some(Arc::new(t)),
                Err(e) => {
                    self.record(p.fail(e).hint(
                        "Point TLS.cafile, TLS.clientfile and TLS.clientkeyfile at readable PEM files.",
                    ));
                    return None;
                }
            }
        } else {
            None
        };

        let mut parts = vec![spec.security_protocol.to_string()];
        match &spec.sasl {
            Some(s) => parts.push(s.mechanism().to_string()),
            None => parts.push("no authentication".into()),
        }
        let mut status = Status::Ok;
        let mut hint = None;
        let mut details = Vec::new();
        if let Some(t) = &tls {
            parts.push(match &t.ca_file {
                Some(ca) => format!("CA {ca}"),
                None => format!("system trust store ({} CAs)", t.root_count),
            });
            if t.has_client_cert() {
                parts.push("client certificate".into());
            }
            if t.insecure {
                status = Status::Warn;
                details
                    .push("TLS certificate verification is disabled (TLS.insecure: true)".into());
                hint = Some(
                    "Without verification anyone on the network path can impersonate the broker. \
                     Set TLS.cafile instead of insecure."
                        .to_string(),
                );
            } else if t.root_count == 0 {
                status = Status::Warn;
                details.push("no trusted CA certificates found".into());
                hint = Some("Install the system CA bundle or set TLS.cafile.".to_string());
            }
        }
        if let Some(p) = provider {
            parts.push(p.name().to_string());
        }
        for t in targets.iter().filter(|t| t.port_assumed) {
            details.push(format!("{}: no port given, assuming 9092", t.raw));
        }
        let mut step = p.with_status(status, parts.join(" · ")).maybe_hint(hint);
        step.details = details;
        self.record(step);
        let registry = profile
            .schema_registry_config()
            .map_err(|e| e.to_string())
            .transpose();
        let source = profile.cluster.source.as_ref().map(|s| s.provider.clone());
        Some(Ctx {
            spec,
            source,
            registry,
            tls,
            provider,
            targets,
        })
    }

    /// An imported entry's provider: its login, and whether the cluster still
    /// exists, is ready and is reachable from here (RFC 0011 "doctor").
    async fn provider(&mut self, profile: &Profile) {
        let Some(source) = &profile.cluster.source else {
            return;
        };
        if !provider::checks_source(&profile.providers, &profile.cluster) {
            return;
        }
        let p = self.begin(Check::Provider, Some(source.provider.as_str()));
        let Some(check) =
            provider::check_source(&profile.providers, &profile.cluster, self.opts.timeout).await
        else {
            self.record(p.skip("no provider to check"));
            return;
        };
        let name = &check.provider;
        let status = match check.status {
            Ok(s) => s,
            Err(e) => {
                self.record(p.fail(e).hint(format!(
                    "Check the provider with `kaf provider status {name}`."
                )));
                return;
            }
        };
        let mut summary = status.identity.clone();
        let mut step_status = Status::Ok;
        let mut hint = None;
        match status.login {
            provider::Login::LoggedIn => {
                if let Some(exp) = status.expires_at {
                    let now = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0, |d| d.as_secs() as i64);
                    let left = exp.as_second() - now;
                    summary.push_str(&format!(
                        ", token valid for {}",
                        human_duration(Duration::from_secs(left.max(0) as u64))
                    ));
                }
            }
            provider::Login::Delegated => {}
            provider::Login::Expired | provider::Login::LoggedOut => {
                step_status = Status::Fail;
                summary.push_str(if status.login == provider::Login::Expired {
                    ", login expired"
                } else {
                    ", not logged in"
                });
                hint = Some(status.notes.first().cloned().unwrap_or_else(|| {
                    format!("Log in again, then check with `kaf provider status {name}`.")
                }));
            }
        }
        let mut details = Vec::new();
        match check.cluster {
            Ok(provider::Lookup::Exists(d)) => {
                details.push(format!(
                    "cluster {} ({}): {}, network {}",
                    profile.cluster.name, d.kind, d.state, d.network
                ));
                if d.state != "ready" {
                    step_status = step_status.max(Status::Warn);
                    hint.get_or_insert_with(|| {
                        format!(
                            "The cluster is {} in the provider; try again when it is ready.",
                            d.state
                        )
                    });
                }
                let private = profile
                    .cluster
                    .source
                    .as_ref()
                    .and_then(|s| s.extra.get("network"))
                    .and_then(|v| v.as_str())
                    == Some("private");
                if private && profile.via().ok().flatten().is_none() {
                    step_status = step_status.max(Status::Warn);
                    hint.get_or_insert_with(|| {
                        "The entry uses private networking: from outside that network, reach it with --via (e.g. --via ssh://bastion).".to_string()
                    });
                }
            }
            Ok(provider::Lookup::Gone) => {
                step_status = Status::Fail;
                details.push(format!("cluster {} no longer exists in {name}", source.id));
                hint = Some(format!(
                    "Remove the entry (`kaf clusters remove {}`), or import the cluster again from `kaf clusters discover {name}`.",
                    profile.cluster.name
                ));
            }
            Ok(provider::Lookup::Unknown) => {}
            Err(e) => {
                step_status = step_status.max(Status::Warn);
                details.push(format!("cannot look the cluster up: {e}"));
            }
        }
        let mut step = match step_status {
            Status::Fail => p.fail(summary),
            Status::Warn => p.warn(summary),
            _ => p.ok(summary),
        };
        step.details = details;
        step.hint = hint;
        self.record(step);
    }

    async fn bootstrap(&mut self, ctx: &Ctx, target: &Target) -> Option<Session> {
        let name = target.raw.as_str();
        let timeout = self.opts.timeout;

        // DNS
        let p = self.begin(Check::Dns, Some(name));
        let addrs: Vec<SocketAddr> = if let Some(ip) = target.ip() {
            self.record(p.ok("IP address, nothing to resolve"));
            vec![SocketAddr::new(ip, target.port)]
        } else {
            let lookup = tokio::time::timeout(
                timeout,
                tokio::net::lookup_host((target.host.as_str(), target.port)),
            )
            .await;
            match lookup {
                Ok(Ok(addrs)) => {
                    let addrs: Vec<SocketAddr> = addrs.collect();
                    if addrs.is_empty() {
                        self.record(
                            p.fail(format!("{} resolves to no addresses", target.host))
                                .hint(hints::dns(&target.host, ctx.provider)),
                        );
                        return None;
                    }
                    let mut ips: Vec<String> = addrs.iter().map(|a| a.ip().to_string()).collect();
                    ips.dedup();
                    self.record(p.ok(ips.join(", ")).data(StepData::Dns {
                        addresses: addrs.iter().map(SocketAddr::ip).collect(),
                    }));
                    addrs
                }
                Ok(Err(e)) => {
                    self.record(
                        p.fail(format!("cannot resolve {}: {e}", target.host))
                            .hint(hints::dns(&target.host, ctx.provider)),
                    );
                    return None;
                }
                Err(_) => {
                    self.record(
                        p.fail(format!("no DNS answer within {}s", timeout.as_secs()))
                            .hint(hints::dns(&target.host, ctx.provider)),
                    );
                    return None;
                }
            }
        };

        // TCP
        let p = self.begin(Check::Tcp, Some(name));
        let (tcp, addr, earlier) = match connect_any(&addrs, timeout).await {
            Ok(c) => c,
            Err(failures) => {
                let (addr, kind, msg) = &failures[0];
                let mut step =
                    p.fail(format!("{addr}: {msg}"))
                        .hint(hints::tcp(*kind, target, ctx.provider));
                for (a, _, m) in failures.iter().skip(1) {
                    step = step.detail(format!("{a}: {m}"));
                }
                self.record(step);
                return None;
            }
        };
        let mut step = p
            .ok(format!("connected to {addr}"))
            .data(StepData::Tcp { address: addr });
        for (a, _, m) in earlier {
            step = step.detail(format!("{a}: {m} (used the next address)"));
        }
        self.record(step);

        // TLS
        let io: Box<dyn Io> = match &ctx.tls {
            None => {
                let p = self.begin(Check::Tls, Some(name));
                self.record(p.skip(format!("not used ({})", ctx.protocol())));
                Box::new(tcp)
            }
            Some(tls) => {
                let p = self.begin(Check::Tls, Some(name));
                match tls.handshake(tcp, &target.host, timeout).await {
                    Ok(hs) => {
                        let step = tls_step(p, &hs, tls.insecure, ctx.protocol());
                        if self.record(step) == Status::Fail {
                            return None;
                        }
                        Box::new(hs.stream)
                    }
                    Err(failure) => {
                        let failure =
                            if matches!(failure, TlsFailure::Closed | TlsFailure::Other(_))
                                && kafka_answers_plaintext(addr, &ctx.spec.client_id, timeout).await
                            {
                                TlsFailure::PlaintextPort
                            } else {
                                failure
                            };
                        self.record(
                            p.fail(tls_summary(&failure))
                                .hint(hints::tls(&failure, ctx.protocol())),
                        );
                        return None;
                    }
                }
            }
        };

        // ApiVersions
        let mut conn = Conn::new(io, &ctx.spec.client_id, timeout);
        let p = self.begin(Check::ApiVersions, Some(name));
        let apis = match api_versions(&mut conn, ctx.provider).await {
            Ok(apis) => apis,
            Err(e) => {
                let step = self.api_versions_failure(p, ctx, target, addr, e).await;
                self.record(step);
                return None;
            }
        };
        self.record(api_versions_step(p, &apis));

        // SASL
        if !self.sasl(ctx, name, &mut conn, &apis).await {
            return None;
        }
        Some(Session {
            conn,
            target: target.clone(),
            addr,
            apis,
        })
    }

    async fn api_versions_failure(
        &mut self,
        p: Pending,
        ctx: &Ctx,
        target: &Target,
        addr: SocketAddr,
        e: WireError,
    ) -> Step {
        let protocol = ctx.protocol();
        let summary = format!("no ApiVersions response: {e}");
        if let (Some(tls), WireError::Io(io)) = (&ctx.tls, &e) {
            let failure = crate::tls::classify_io(io, tls.has_client_cert());
            if matches!(
                failure,
                TlsFailure::ClientCertRequired | TlsFailure::ClientCertRejected
            ) {
                return p
                    .fail(tls_summary(&failure))
                    .hint(hints::tls(&failure, protocol));
            }
        }
        let failure = match &e {
            WireError::TlsResponse => ApiFailure::TlsExpected,
            WireError::Closed
                if ctx.tls.is_none() && speaks_tls(addr, &target.host, self.opts.timeout).await =>
            {
                ApiFailure::TlsExpected
            }
            WireError::Closed | WireError::Io(_) => ApiFailure::Closed,
            WireError::Timeout(_) => ApiFailure::Timeout,
            WireError::Protocol(_) => ApiFailure::NotKafka,
        };
        let summary = if failure == ApiFailure::TlsExpected {
            "the port expects TLS".to_string()
        } else {
            summary
        };
        p.fail(summary).hint(hints::api_versions(failure, protocol))
    }

    /// SASL handshake and authentication. Returns false on a fatal failure.
    async fn sasl(&mut self, ctx: &Ctx, name: &str, conn: &mut Conn, apis: &BrokerApis) -> bool {
        let Some(spec) = &ctx.spec.sasl else {
            let p = self.begin(Check::SaslHandshake, Some(name));
            self.record(p.skip(format!("not used ({})", ctx.protocol())));
            return true;
        };
        let mechanism = spec.mechanism();
        let p = self.begin(Check::SaslHandshake, Some(name));
        let step = match sasl::handshake(conn, mechanism).await {
            Ok(sasl::Handshake::Accepted { mechanisms }) => p
                .ok(format!(
                    "{mechanism} enabled (broker offers {})",
                    mechanisms.join(", ")
                ))
                .data(StepData::Sasl { mechanisms }),
            Ok(sasl::Handshake::Unsupported { mechanisms }) => p
                .fail(format!(
                    "broker does not offer {mechanism}; it offers {}",
                    if mechanisms.is_empty() {
                        "nothing".to_string()
                    } else {
                        mechanisms.join(", ")
                    }
                ))
                .hint(hints::sasl_mechanism(mechanism, &mechanisms, ctx.provider))
                .data(StepData::Sasl { mechanisms }),
            Ok(sasl::Handshake::NotSasl) => p
                .fail("the listener does not use SASL")
                .hint(hints::sasl_not_enabled(ctx.protocol())),
            Ok(sasl::Handshake::Error(code)) => {
                p.fail(format!("SaslHandshake failed with error code {code}"))
            }
            Err(e) => p.fail(format!("SaslHandshake failed: {e}")).hint(
                "The broker dropped the SASL handshake. Check security-protocol and the port \
                 (SASL listeners are often separate ports).",
            ),
        };
        if self.record(step) == Status::Fail {
            return false;
        }

        let p = self.begin(Check::SaslAuthenticate, Some(name));
        let Some(version) = negotiate(apis, 36, 0..=2) else {
            self.record(
                p.fail("the broker does not support SaslAuthenticate (Kafka < 1.0)")
                    .hint(hints::UPGRADE_BROKER),
            );
            return false;
        };
        let step = match sasl::authenticate(conn, spec, version).await {
            Ok(lifetime) => {
                let user = match spec {
                    kaf_core::client::SaslSpec::Plain { username, .. }
                    | kaf_core::client::SaslSpec::ScramSha256 { username, .. }
                    | kaf_core::client::SaslSpec::ScramSha512 { username, .. } => {
                        format!("authenticated as {username} ({mechanism})")
                    }
                    kaf_core::client::SaslSpec::OAuthBearerToken { .. }
                    | kaf_core::client::SaslSpec::OAuthBearerOidc(_) => {
                        format!("authenticated with an {mechanism} token")
                    }
                    kaf_core::client::SaslSpec::OAuthBearerProvider { .. } => {
                        format!("authenticated with the provider's {mechanism} token")
                    }
                    kaf_core::client::SaslSpec::AwsMskIam(_) => {
                        format!("authenticated with AWS credentials ({mechanism})")
                    }
                };
                let step = p.ok(user);
                if lifetime > 0 {
                    step.detail(format!(
                        "session lifetime {} (the client re-authenticates, KIP-368)",
                        human_duration(Duration::from_millis(lifetime.unsigned_abs()))
                    ))
                } else {
                    step
                }
            }
            Err(sasl::AuthError::Rejected { code, message }) => p
                .fail(if message.is_empty() {
                    format!("authentication failed (error code {code})")
                } else {
                    message
                })
                .hint(auth_hint(ctx, spec, mechanism)),
            Err(sasl::AuthError::Wire(WireError::Closed)) => p
                .fail("the broker closed the connection during authentication")
                .hint(auth_hint(ctx, spec, mechanism)),
            Err(sasl::AuthError::Wire(e)) => p.fail(format!("authentication failed: {e}")),
            Err(sasl::AuthError::Protocol(m)) => p.fail(format!("authentication failed: {m}")),
            Err(sasl::AuthError::Delegated) => p.skip(format!(
                "{mechanism} is verified by the kaf client step below"
            )),
            Err(sasl::AuthError::Token(m)) => p.fail(format!("no token from the provider: {m}")),
        };
        self.record(step) != Status::Fail
    }

    async fn metadata(&mut self, ctx: &Ctx, session: &mut Session) -> Option<MetadataInfo> {
        let p = self.begin(Check::Metadata, None);
        let Some(version) = negotiate(&session.apis, 3, 1..=12) else {
            self.record(
                p.fail("the broker does not support Metadata v1+")
                    .hint(hints::UPGRADE_BROKER),
            );
            return None;
        };
        let req = MetadataRequest::default()
            .with_topics(Some(Vec::new()))
            .with_allow_auto_topic_creation(false);
        match session.conn.call(&req, version).await {
            Ok(resp) => {
                let mut brokers: Vec<BrokerAddr> = resp
                    .brokers
                    .iter()
                    .map(|b| BrokerAddr {
                        id: b.node_id.0,
                        host: b.host.to_string(),
                        port: b.port,
                        rack: b.rack.as_ref().map(|r| r.to_string()),
                    })
                    .collect();
                brokers.sort_by_key(|b| b.id);
                let info = MetadataInfo {
                    cluster_id: resp.cluster_id.as_ref().map(|c| c.to_string()),
                    controller_id: resp.controller_id.0,
                    brokers,
                };
                if info.brokers.is_empty() {
                    self.record(p.fail("the cluster reports no brokers").hint(
                        "Brokers may still be starting up or fenced. Check the broker logs.",
                    ));
                    return None;
                }
                let n = info.brokers.len();
                let mut summary = format!("{n} broker{}", if n == 1 { "" } else { "s" });
                if info.controller_id >= 0 {
                    summary.push_str(&format!(" · controller {}", info.controller_id));
                }
                if let Some(id) = &info.cluster_id {
                    summary.push_str(&format!(" · cluster {id}"));
                }
                let mut step = p.ok(summary);
                for b in &info.brokers {
                    step = step.detail(format!(
                        "broker {} advertises {}{}",
                        b.id,
                        b.address(),
                        b.rack
                            .as_ref()
                            .map(|r| format!(" (rack {r})"))
                            .unwrap_or_default()
                    ));
                }
                self.record(step.data(StepData::Metadata(info.clone())));
                self.refine_flavor(ctx, session, &info).await;
                Some(info)
            }
            Err(e) => {
                // A SASL listener closes the connection on any request other
                // than ApiVersions/SaslHandshake before authentication.
                let mut step = p.fail(format!("Metadata request failed: {e}"));
                if ctx.spec.sasl.is_none()
                    && matches!(e, WireError::Closed)
                    && let Some(mechanisms) = self.sasl_offered(ctx, session).await
                {
                    step = p_fail_sasl(step, &mechanisms, ctx.tls.is_some());
                }
                self.record(step);
                None
            }
        }
    }

    /// ApiVersions cannot always tell Redpanda from other Kafka-compatible
    /// brokers; the cluster ID (and, as a tie-breaker, the admin API) can.
    /// Updates the earlier ApiVersions step in place.
    async fn refine_flavor(&mut self, ctx: &Ctx, session: &mut Session, meta: &MetadataInfo) {
        let mut changed = flavor::refine(
            &mut session.apis,
            meta.cluster_id.as_deref(),
            &Admin::Absent,
        );
        let mut remark = false;
        if !changed && ctx.provider.is_none() && matches!(session.apis.flavor, Flavor::Kafka) {
            let admin = redpanda_admin(
                &session.target.host,
                self.opts.admin_port,
                &meta.brokers,
                self.opts.timeout,
            )
            .await;
            let before = session.apis.evidence.len();
            changed = flavor::refine(&mut session.apis, meta.cluster_id.as_deref(), &admin);
            remark = !changed && session.apis.evidence.len() > before;
        }
        let apis = &session.apis;
        if !changed && !remark {
            return;
        }
        let name = Some(session.target.raw.as_str());
        if let Some(step) = self
            .steps
            .iter_mut()
            .rev()
            .find(|s| s.check == Check::ApiVersions && s.target.as_deref() == name)
        {
            if changed {
                step.summary = api_summary(apis);
                step.details.push(format!(
                    "identified as {} by {}",
                    apis.flavor.label(),
                    apis.evidence.join(", ")
                ));
            } else if let Some(note) = apis.evidence.last() {
                step.details.push(note.clone());
            }
            step.data = Some(StepData::ApiVersions(apis.clone()));
        }
    }

    /// Mechanisms a listener offers, probed on a fresh connection.
    async fn sasl_offered(&self, ctx: &Ctx, session: &Session) -> Option<Vec<String>> {
        let timeout = self.opts.timeout;
        let tcp = tokio::time::timeout(timeout, TcpStream::connect(session.addr))
            .await
            .ok()?
            .ok()?;
        let io: Box<dyn Io> = match &ctx.tls {
            Some(tls) => Box::new(
                tls.handshake(tcp, &session.target.host, timeout)
                    .await
                    .ok()?
                    .stream,
            ),
            None => Box::new(tcp),
        };
        let mut conn = Conn::new(io, &ctx.spec.client_id, timeout);
        match sasl::handshake(&mut conn, "PLAIN").await.ok()? {
            sasl::Handshake::Accepted { mechanisms }
            | sasl::Handshake::Unsupported { mechanisms } => Some(mechanisms),
            _ => None,
        }
    }

    async fn advertised(&mut self, ctx: &Ctx, bootstrap: &Target, meta: &MetadataInfo) -> bool {
        let p = self.begin(Check::AdvertisedListeners, None);
        let mut set = JoinSet::new();
        for (i, b) in meta.brokers.iter().enumerate() {
            let b = b.clone();
            let tls = ctx.tls.clone();
            let timeout = self.opts.timeout;
            set.spawn(async move { (i, check_listener(b, tls, timeout).await) });
        }
        let mut results: Vec<(usize, ListenerResult)> = Vec::new();
        while let Some(r) = set.join_next().await {
            match r {
                Ok(r) => results.push(r),
                Err(e) => {
                    self.record(p.fail(format!("listener check crashed: {e}")));
                    return false;
                }
            }
        }
        results.sort_by_key(|(i, _)| *i);
        let total = results.len();
        let failed: Vec<&ListenerResult> = results
            .iter()
            .map(|(_, r)| r)
            .filter(|r| r.check.status == Status::Fail)
            .collect();
        let checks: Vec<ListenerCheck> = results.iter().map(|(_, r)| r.check.clone()).collect();

        let step = if failed.is_empty() {
            let addrs: Vec<&str> = checks.iter().map(|c| c.address.as_str()).collect();
            p.ok(format!(
                "{total} of {total} reachable: {}",
                abbreviate(&addrs, 3)
            ))
        } else {
            let mut step = p.fail(format!(
                "{} of {total} advertised broker{} not reachable from here",
                failed.len(),
                if total == 1 { "" } else { "s" }
            ));
            for r in &failed {
                step = step.detail(format!(
                    "broker {} {}: {}",
                    r.check.id,
                    r.check.address,
                    r.check.error.as_deref().unwrap_or("unreachable")
                ));
            }
            let first = failed[0];
            let hint = match (&first.listener, &first.tls) {
                (Some(f), _) => hints::advertised(bootstrap, &first.host, *f),
                (None, Some(t)) => format!(
                    "Broker {} ({}): {}",
                    first.check.id,
                    first.check.address,
                    hints::tls(t, ctx.protocol())
                ),
                (None, None) => "Check advertised.listeners on the brokers.".into(),
            };
            step.hint(hint)
        };
        self.record(step.data(StepData::Listeners { brokers: checks })) != Status::Fail
    }

    /// Through a `via` tunnel (RFC 0007): set up the tunnel, check that each
    /// bootstrap server maps to a reachable target, then connect the client
    /// through it. The raw DNS/TCP/TLS/SASL steps need direct sockets and are
    /// not run; the client step covers them end to end.
    async fn run_tunneled(&mut self, ctx: &mut Ctx, via: &Via) {
        let p = self.begin(Check::Tunnel, None);
        let route = match tokio::time::timeout(self.opts.timeout, via::start(via)).await {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                self.record(p.fail(e.to_string()).hint(tunnel_hint(via)));
                return;
            }
            Err(_) => {
                self.record(
                    p.fail(format!(
                        "setting up {via} timed out after {}s",
                        self.opts.timeout.as_secs()
                    ))
                    .hint(tunnel_hint(via)),
                );
                return;
            }
        };
        let mut details = Vec::new();
        let mut failures = Vec::new();
        for t in &ctx.targets {
            let addr = format!("{}:{}", t.host, t.port);
            let probe = tokio::time::timeout(self.opts.timeout, route.probe(&t.host, t.port)).await;
            match probe {
                Ok(Ok(Some(to))) => details.push(format!("{addr} → {to}")),
                Ok(Ok(None)) => details.push(format!("{addr}: not checked (external proxy)")),
                Ok(Err(e)) => failures.push(e),
                Err(_) => failures.push(format!("{addr}: timed out")),
            }
        }
        let summary = route.description().to_string();
        let mut step = if failures.is_empty() {
            p.ok(summary)
        } else if !details.is_empty() {
            p.warn(format!("{summary}: some bootstrap servers are unreachable"))
        } else {
            p.fail(failures.join("; "))
        };
        for d in details.into_iter().chain(failures.iter().cloned()) {
            step = step.detail(d);
        }
        if step.status != Status::Ok {
            step = step.hint(tunnel_hint(via));
        }
        if self.record(step) == Status::Fail {
            return;
        }
        ctx.spec.proxy = route.proxy();
        if !self.opts.kafka {
            self.registry(ctx, route.proxy()).await;
            return;
        }
        let Some(client) = self.client(ctx).await else {
            return;
        };
        self.bootstrap_ok = true;
        if self.opts.probes {
            self.probes(ctx, &client).await;
        }
        self.registry(ctx, route.proxy()).await;
        drop(route);
    }

    async fn client(&mut self, ctx: &Ctx) -> Option<Client> {
        let p = self.begin(Check::Client, None);
        let mut spec = ctx.spec.clone();
        spec.timeout = self.opts.timeout;
        let result = match Client::connect(&spec).await {
            Ok(c) => c.describe_cluster().await.map(|info| (c, info)),
            Err(e) => Err(e),
        };
        match result {
            Ok((client, info)) => {
                let n = info.brokers.len();
                self.record(p.ok(format!(
                    "connected; DescribeCluster lists {n} broker{}",
                    if n == 1 { "" } else { "s" }
                )));
                Some(client)
            }
            Err(e) => {
                let hint = client_hint(&e, ctx);
                self.record(p.fail(e.to_string()).hint(hint));
                None
            }
        }
    }

    async fn probes(&mut self, ctx: &Ctx, client: &Client) {
        let p = self.begin(Check::DescribeTopics, None);
        let step = match client.list_topics(false).await {
            Ok(topics) if topics.is_empty() && ctx.spec.sasl.is_some() => p.ok(
                "no topics visible (with ACLs this can also mean no Describe permission on any topic)",
            ),
            Ok(topics) => p
                .ok(format!(
                    "{} topic{} visible",
                    topics.len(),
                    if topics.len() == 1 { "" } else { "s" }
                ))
                .data(StepData::Count {
                    count: topics.len(),
                }),
            Err(e) => {
                let hint = e
                    .kafka_code()
                    .and_then(|c| hints::authorization(c, "describe topics"));
                p.warn(format!("cannot list topics: {e}")).maybe_hint(hint)
            }
        };
        self.record(step);

        let p = self.begin(Check::ListGroups, None);
        let step = match client.probe_list_groups().await {
            Ok(n) => p
                .ok(format!(
                    "{n} consumer group{} visible",
                    if n == 1 { "" } else { "s" }
                ))
                .data(StepData::Count { count: n }),
            Err(e) => {
                let hint = e
                    .kafka_code()
                    .and_then(|c| hints::authorization(c, "list consumer groups"));
                p.warn(format!("cannot list consumer groups: {e}"))
                    .maybe_hint(hint)
            }
        };
        self.record(step);
    }
}

fn tunnel_hint(via: &Via) -> String {
    match via {
        Via::K8s { namespace, .. } => {
            let ns = namespace
                .as_deref()
                .map(|n| format!(" -n {n}"))
                .unwrap_or_default();
            format!(
                "Check the kube context (`kubectl get pods{ns}`) and RBAC (`kubectl auth can-i create pods/portforward{ns}`). Brokers must be in-cluster addresses: <pod>.<service>.<namespace>.svc or <service>.<namespace>.svc; list clusters with `kaf k8s ls`."
            )
        }
        Via::Ssh(t) => format!(
            "Check that `ssh -W HOST:PORT {t}` works on its own (keys, agent, known_hosts, ProxyJump in ~/.ssh/config)."
        ),
        Via::Socks5 { address, .. } => {
            format!(
                "Check that the SOCKS5 proxy at {address} is running and allows the broker addresses."
            )
        }
        Via::Direct => "Remove via or use --via direct.".into(),
    }
}

fn p_fail_sasl(step: Step, mechanisms: &[String], tls: bool) -> Step {
    let mut step = step;
    step.summary = format!(
        "the broker closed the connection: this listener requires SASL ({})",
        mechanisms.join(", ")
    );
    step.hint(hints::sasl_required(mechanisms, tls))
}

fn client_hint(e: &ClientError, ctx: &Ctx) -> String {
    if let Some(h) = e
        .kafka_code()
        .and_then(|c| hints::authorization(c, "describe the cluster"))
    {
        return h;
    }
    match e {
        ClientError::Auth(_) => match &ctx.spec.sasl {
            Some(s) => hints::sasl_auth_failed(s.mechanism(), ctx.provider),
            None => "Check the TLS and SASL settings of the cluster.".into(),
        },
        _ => "The step-by-step checks passed but kaf's client did not. Retry; if it persists, \
              run with -v and attach `kaf doctor -o json` to a bug report."
            .into(),
    }
}

async fn api_versions(
    conn: &mut Conn,
    provider: Option<Provider>,
) -> Result<BrokerApis, WireError> {
    let req = ApiVersionsRequest::default()
        .with_client_software_name(StrBytes::from_static_str("kaf"))
        .with_client_software_version(StrBytes::from_static_str(env!("CARGO_PKG_VERSION")));
    let mut version = 3;
    let mut resp = conn.call(&req, version).await?;
    if resp.error_code == UNSUPPORTED_VERSION {
        // The broker answered in v0 format and lists the versions it supports.
        version = resp
            .api_keys
            .iter()
            .find(|k| k.api_key == 18)
            .map_or(0, |k| k.max_version.clamp(0, 2));
        resp = conn.call(&req, version).await?;
    }
    if resp.error_code != 0 {
        return Err(WireError::Protocol(format!(
            "ApiVersions error code {}",
            resp.error_code
        )));
    }
    Ok(flavor::broker_apis(&resp, version, provider))
}

fn api_summary(apis: &BrokerApis) -> String {
    let mut summary = apis.flavor.label().to_string();
    if let Some(v) = &apis.version_hint {
        summary.push(' ');
        summary.push_str(v);
    }
    if apis.kraft == Some(true) {
        summary.push_str(" (KRaft)");
    }
    summary.push_str(&format!(" · {} APIs", apis.apis.len()));
    summary
}

/// Asks the Redpanda admin API on `host:port` which node it is, and whether
/// that is the broker we diagnose (see [`flavor::tie_admin`]).
async fn redpanda_admin(host: &str, port: u16, brokers: &[BrokerAddr], timeout: Duration) -> Admin {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let timeout = timeout.min(Duration::from_secs(2));
    let address = crate::target::join_host_port(host, i32::from(port));
    let Ok(Ok(mut tcp)) = tokio::time::timeout(timeout, TcpStream::connect((host, port))).await
    else {
        return Admin::Absent;
    };
    let request =
        format!("GET /v1/node_config HTTP/1.0\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    let exchange = async {
        tcp.write_all(request.as_bytes()).await?;
        let mut buf = Vec::new();
        tcp.take(256 * 1024).read_to_end(&mut buf).await?;
        Ok::<_, std::io::Error>(buf)
    };
    let node = match tokio::time::timeout(timeout, exchange).await {
        Ok(Ok(buf)) => flavor::parse_admin_node(&String::from_utf8_lossy(&buf)),
        _ => None,
    };
    match node {
        None => Admin::Absent,
        Some(n) if flavor::tie_admin(&n, brokers) => Admin::Tied { address },
        Some(_) => Admin::Unrelated { address },
    }
}

fn api_versions_step(p: Pending, apis: &BrokerApis) -> Step {
    let summary = api_summary(apis);
    let key_ranges: Vec<String> = [
        (0, "Produce"),
        (1, "Fetch"),
        (3, "Metadata"),
        (36, "SaslAuthenticate"),
    ]
    .iter()
    .filter_map(|&(k, name)| {
        apis.range(k)
            .map(|r| format!("{name} v{}–{}", r.min, r.max))
    })
    .collect();
    let too_old = apis.range(1).is_some_and(|f| f.max < 10);
    let step = if too_old {
        p.warn(summary).hint(format!(
            "The broker is older than Kafka 2.1 (Fetch < v10). {}",
            hints::UPGRADE_BROKER,
        ))
    } else {
        p.ok(summary)
    };
    step.detail(key_ranges.join(" · "))
        .data(StepData::ApiVersions(apis.clone()))
}

fn tls_step(
    p: Pending,
    hs: &crate::tls::Handshake,
    insecure: bool,
    protocol: SecurityProtocol,
) -> Step {
    let info = &hs.info;
    let mut head = Vec::new();
    if let Some(v) = &info.version {
        head.push(v.clone());
    }
    let mut step = match (&hs.failure, insecure) {
        (Some(f), true) => {
            head.push(format!("NOT verified (insecure): {}", tls_summary(f)));
            p.warn(head.join(" · ")).hint(hints::tls(f, protocol))
        }
        (Some(f), false) => {
            head.push(tls_summary(f));
            p.fail(head.join(" · ")).hint(hints::tls(f, protocol))
        }
        (None, _) => {
            head.push("certificate verified".into());
            match info.chain.first() {
                Some(leaf) if leaf.days_left < EXPIRY_WARN_DAYS => {
                    head.push(format!("expires in {} days", leaf.days_left));
                    p.warn(head.join(" · ")).hint(
                        "Renew the broker certificate soon; clients will fail once it expires.",
                    )
                }
                Some(leaf) => {
                    head.push(format!(
                        "expires {} ({} days)",
                        date(&leaf.not_after),
                        leaf.days_left
                    ));
                    p.ok(head.join(" · "))
                }
                None => p.ok(head.join(" · ")),
            }
        }
    };
    for (i, c) in info.chain.iter().enumerate() {
        let role = if i == 0 { "cert" } else { "  ca" };
        step = step.detail(format!(
            "{role} {} · issuer {} · until {}",
            c.subject,
            c.issuer,
            date(&c.not_after)
        ));
        if i == 0 {
            step = step.detail(format!(
                " SAN {} ({})",
                if c.subject_alt_names.is_empty() {
                    "none".to_string()
                } else {
                    abbreviate(
                        &c.subject_alt_names
                            .iter()
                            .map(String::as_str)
                            .collect::<Vec<_>>(),
                        6,
                    )
                },
                if info.name_matches {
                    format!("matches {}", info.server_name)
                } else {
                    format!("does not match {}", info.server_name)
                }
            ));
        }
    }
    step.data(StepData::Tls(info.clone()))
}

fn tls_summary(f: &TlsFailure) -> String {
    match f {
        TlsFailure::PlaintextPort => "handshake failed: the port speaks plaintext Kafka".into(),
        TlsFailure::Closed => "the server closed the connection during the handshake".into(),
        TlsFailure::UnknownIssuer { self_signed, .. } => if *self_signed {
            "certificate not trusted (self-signed)"
        } else {
            "certificate not trusted (unknown issuer)"
        }
        .into(),
        TlsFailure::NameMismatch { server_name, .. } => {
            format!("certificate not valid for {server_name}")
        }
        TlsFailure::Expired { not_after } => format!("certificate expired {}", date(not_after)),
        TlsFailure::NotYetValid { not_before } => {
            format!("certificate not valid before {}", date(not_before))
        }
        TlsFailure::ClientCertRequired => "the broker requires a client certificate".into(),
        TlsFailure::ClientCertRejected => "the broker rejected the client certificate".into(),
        TlsFailure::NoCommonVersion => "no common TLS version or cipher suite".into(),
        TlsFailure::Other(m) => m.clone(),
    }
}

fn date(rfc3339: &str) -> &str {
    rfc3339.get(..10).unwrap_or(rfc3339)
}

fn negotiate(apis: &BrokerApis, key: i16, ours: RangeInclusive<i16>) -> Option<i16> {
    let r = apis.range(key)?;
    let max = r.max.min(*ours.end());
    (max >= r.min.max(*ours.start())).then_some(max)
}

type TcpFailures = Vec<(SocketAddr, TcpFailure, String)>;

async fn connect_any(
    addrs: &[SocketAddr],
    timeout: Duration,
) -> Result<(TcpStream, SocketAddr, TcpFailures), TcpFailures> {
    let mut failures = Vec::new();
    for &addr in addrs {
        match tokio::time::timeout(timeout, TcpStream::connect(addr)).await {
            Ok(Ok(s)) => {
                // Small requests; don't wait for Nagle.
                let _ = s.set_nodelay(true);
                return Ok((s, addr, failures));
            }
            Ok(Err(e)) => failures.push((addr, tcp_failure(&e), e.to_string())),
            Err(_) => failures.push((
                addr,
                TcpFailure::Timeout,
                format!("no connection within {}s", timeout.as_secs()),
            )),
        }
    }
    Err(failures)
}

fn tcp_failure(e: &std::io::Error) -> TcpFailure {
    match e.kind() {
        ErrorKind::ConnectionRefused => TcpFailure::Refused,
        ErrorKind::TimedOut => TcpFailure::Timeout,
        ErrorKind::HostUnreachable | ErrorKind::NetworkUnreachable => TcpFailure::Unreachable,
        _ => TcpFailure::Other,
    }
}

/// Whether `addr` answers ApiVersions in plaintext (to explain a failed TLS
/// handshake).
async fn kafka_answers_plaintext(addr: SocketAddr, client_id: &str, timeout: Duration) -> bool {
    let Ok(Ok(tcp)) = tokio::time::timeout(timeout, TcpStream::connect(addr)).await else {
        return false;
    };
    let mut conn = Conn::new(Box::new(tcp), client_id, timeout);
    api_versions(&mut conn, None).await.is_ok()
}

/// Whether `addr` completes a TLS handshake (to explain a plaintext
/// connection being closed). Any certificate is accepted here.
async fn speaks_tls(addr: SocketAddr, host: &str, timeout: Duration) -> bool {
    let Ok(setup) = TlsSetup::load_permissive() else {
        return false;
    };
    let Ok(Ok(tcp)) = tokio::time::timeout(timeout, TcpStream::connect(addr)).await else {
        return false;
    };
    setup.handshake(tcp, host, timeout).await.is_ok()
}

struct ListenerResult {
    check: ListenerCheck,
    host: String,
    listener: Option<ListenerFailure>,
    tls: Option<TlsFailure>,
}

async fn check_listener(
    b: BrokerAddr,
    tls: Option<Arc<TlsSetup>>,
    timeout: Duration,
) -> ListenerResult {
    let address = b.address();
    let mut check = ListenerCheck {
        id: b.id,
        address,
        status: Status::Ok,
        resolved: Vec::new(),
        error: None,
    };
    let fail = |mut check: ListenerCheck, msg: String, listener, tls| {
        check.status = Status::Fail;
        check.error = Some(msg);
        ListenerResult {
            check,
            host: b.host.clone(),
            listener,
            tls,
        }
    };
    let Ok(port) = u16::try_from(b.port) else {
        return fail(
            check,
            format!("invalid port {}", b.port),
            Some(ListenerFailure::Unreachable),
            None,
        );
    };
    let addrs: Vec<SocketAddr> =
        match tokio::time::timeout(timeout, tokio::net::lookup_host((b.host.as_str(), port))).await
        {
            Ok(Ok(a)) => a.collect(),
            Ok(Err(e)) => {
                return fail(
                    check,
                    format!("does not resolve ({e})"),
                    Some(ListenerFailure::Unresolvable),
                    None,
                );
            }
            Err(_) => {
                return fail(
                    check,
                    "DNS lookup timed out".into(),
                    Some(ListenerFailure::Unresolvable),
                    None,
                );
            }
        };
    check.resolved = addrs.iter().map(SocketAddr::ip).collect();
    let tcp = match connect_any(&addrs, timeout).await {
        Ok((tcp, _, _)) => tcp,
        Err(failures) => {
            let (kind, msg) = failures
                .first()
                .map(|(_, k, m)| (*k, m.clone()))
                .unwrap_or((TcpFailure::Other, "no addresses".into()));
            let lf = match kind {
                TcpFailure::Refused => ListenerFailure::Refused,
                TcpFailure::Timeout => ListenerFailure::Timeout,
                TcpFailure::Unreachable | TcpFailure::Other => ListenerFailure::Unreachable,
            };
            return fail(check, msg, Some(lf), None);
        }
    };
    if let Some(tls) = tls {
        match tls.handshake(tcp, &b.host, timeout).await {
            Ok(hs) => {
                if let Some(f) = hs.failure
                    && !tls.insecure
                {
                    return fail(check, tls_summary(&f), None, Some(f));
                }
            }
            Err(f) => return fail(check, tls_summary(&f), None, Some(f)),
        }
    }
    ListenerResult {
        check,
        host: b.host.clone(),
        listener: None,
        tls: None,
    }
}

fn abbreviate(items: &[&str], max: usize) -> String {
    if items.len() <= max {
        items.join(", ")
    } else {
        format!(
            "{}, … (+{} more)",
            items[..max].join(", "),
            items.len() - max
        )
    }
}

/// Why authentication may have failed: the provider's token, or the
/// configured credentials.
fn auth_hint(ctx: &Ctx, spec: &kaf_core::client::SaslSpec, mechanism: &str) -> String {
    match spec {
        kaf_core::client::SaslSpec::OAuthBearerProvider { .. } => {
            hints::provider_token_rejected(ctx.source.as_deref(), ctx.provider)
        }
        _ => hints::sasl_auth_failed(mechanism, ctx.provider),
    }
}

fn human_duration(d: Duration) -> String {
    let s = d.as_secs();
    if s >= 3600 && s.is_multiple_of(3600) {
        format!("{}h", s / 3600)
    } else if s >= 60 {
        format!("{}m", s / 60)
    } else {
        format!("{s}s")
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;

    use kaf_core::client::token::{Token, TokenError, TokenSource};

    use super::*;

    struct NoToken;

    impl TokenSource for NoToken {
        fn token(&self) -> Pin<Box<dyn Future<Output = Result<Token, TokenError>> + Send + '_>> {
            Box::pin(async { Err(TokenError("unused".into())) })
        }
    }

    #[test]
    fn a_rejected_provider_token_points_at_the_provider() {
        let config = kaf_core::config::Config::parse(
            "current-cluster: a\nclusters:\n- name: a\n  brokers: [x:9092]\n",
        )
        .unwrap();
        let spec = Profile::select(&config, &Default::default())
            .unwrap()
            .connect_spec()
            .unwrap();
        let ctx = Ctx {
            spec,
            source: Some("acme".into()),
            registry: None,
            tls: None,
            provider: Some(Provider::Redpanda),
            targets: Vec::new(),
        };
        let token = kaf_core::client::SaslSpec::OAuthBearerProvider {
            source: Arc::new(NoToken),
            extensions: Vec::new(),
        };
        let h = auth_hint(&ctx, &token, "OAUTHBEARER");
        assert!(
            h.contains("kaf provider status acme") && h.contains("serverless"),
            "{h}"
        );
        let scram = kaf_core::client::SaslSpec::ScramSha256 {
            username: "u".into(),
            password: "p".into(),
        };
        let h = auth_hint(&ctx, &scram, "SCRAM-SHA-256");
        assert!(
            h.contains("SASL.username") && !h.contains("provider status"),
            "{h}"
        );
    }
}
