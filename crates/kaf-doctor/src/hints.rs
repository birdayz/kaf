//! Hint selection: given what failed and what we know about the cluster,
//! say what to try. Pure functions, so every hint is unit-tested.

use kaf_core::client::SecurityProtocol;

use crate::target::{HostKind, Provider, Target, host_kind};

pub(crate) const UPGRADE_BROKER: &str =
    "Upgrade to Kafka 2.4 or later. Kafka 2.1–2.3 support only some commands.";

/// Ports managed services use, so a wrong port gets a specific hint.
fn provider_ports(p: Provider) -> &'static str {
    match p {
        Provider::Msk => {
            "MSK ports: 9092 plaintext, 9094 TLS, 9096 SASL/SCRAM, 9098 IAM (public access: 9194, 9196, 9198)"
        }
        Provider::Confluent => "Confluent Cloud listens on 9092 with SASL_SSL",
        Provider::Redpanda => "Redpanda Cloud listens on 9092 with SASL_SSL",
        Provider::EventHubs => "Event Hubs listens on 9093 with SASL_SSL",
    }
}

pub(crate) fn dns(host: &str, provider: Option<Provider>) -> String {
    match host_kind(host) {
        HostKind::Kubernetes => format!(
            "{host} is a Kubernetes service name; it only resolves inside the cluster. \
             Connect through a tunnel (`via: k8s://CONTEXT/NAMESPACE` on the cluster, RFC 0007) \
             or use the address of an external listener."
        ),
        HostKind::SingleLabel => format!(
            "{host} has no domain: Docker container and compose service names only resolve \
             inside their Docker network. From the host, use the published port, e.g. localhost:PORT."
        ),
        _ => {
            let mut h = format!(
                "Check the spelling of {host}, and whether it needs a VPN or private DNS \
                 (try `nslookup {host}`)."
            );
            if let Some(p) = provider {
                h.push_str(&format!(
                    " {} clusters with private networking only resolve inside the peered network.",
                    p.name()
                ));
            }
            h
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TcpFailure {
    Refused,
    Timeout,
    Unreachable,
    Other,
}

pub(crate) fn tcp(f: TcpFailure, t: &Target, provider: Option<Provider>) -> String {
    let ports = provider.map(provider_ports);
    let mut h = match f {
        TcpFailure::Refused => {
            let mut h = format!("Nothing is listening on {}:{}.", t.host, t.port);
            if matches!(host_kind(&t.host), HostKind::Loopback) {
                h.push_str(" Is the broker running (`docker ps`) and is the port published?");
            } else {
                h.push_str(" Is the broker running, and is this the right port?");
            }
            h
        }
        TcpFailure::Timeout => format!(
            "No answer from {}:{}: a firewall, security group or private network is dropping \
             the connection. Managed clusters with private networking need a VPN, peering or a \
             bastion (`via: ssh://...`).",
            t.host, t.port
        ),
        TcpFailure::Unreachable => format!(
            "This machine has no route to {}. Check VPN and network settings.",
            t.host
        ),
        TcpFailure::Other => format!("Check that {}:{} is reachable from here.", t.host, t.port),
    };
    if t.port_assumed {
        h.push_str(" No port was configured, so 9092 was assumed.");
    }
    if let Some(ports) = ports {
        h.push(' ');
        h.push_str(ports);
        h.push('.');
    }
    h
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TlsFailure {
    /// The handshake failed and the port answered plaintext Kafka.
    PlaintextPort,
    /// The server closed the connection during the handshake.
    Closed,
    UnknownIssuer {
        ca_file: Option<String>,
        self_signed: bool,
    },
    NameMismatch {
        server_name: String,
        names: Vec<String>,
    },
    Expired {
        not_after: String,
    },
    NotYetValid {
        not_before: String,
    },
    ClientCertRequired,
    ClientCertRejected,
    NoCommonVersion,
    Other(String),
}

pub(crate) fn tls(f: &TlsFailure, protocol: SecurityProtocol) -> String {
    let insecure = "As a last resort for testing only, `TLS: {insecure: true}` skips verification.";
    match f {
        TlsFailure::PlaintextPort => format!(
            "This port speaks plaintext Kafka, not TLS. Use security-protocol {} or the broker's TLS port.",
            if protocol.uses_sasl() {
                "SASL_PLAINTEXT"
            } else {
                "PLAINTEXT"
            }
        ),
        TlsFailure::Closed => {
            "The server closed the connection during the TLS handshake. The port may \
             not use TLS, or the broker requires a client certificate (TLS.clientfile and \
             TLS.clientkeyfile)."
                .into()
        }
        TlsFailure::UnknownIssuer {
            ca_file: Some(ca),
            self_signed,
        } => format!(
            "The broker's certificate{} was not issued by the CA in {ca}. Set TLS.cafile to the \
             CA certificate that signed the broker certificate (PEM). {insecure}",
            if *self_signed {
                " is self-signed and"
            } else {
                ""
            }
        ),
        TlsFailure::UnknownIssuer {
            ca_file: None,
            self_signed,
        } => format!(
            "{} The system trust store does not trust it. Set TLS.cafile to the CA certificate \
             (PEM) that signed it. {insecure}",
            if *self_signed {
                "The broker uses a self-signed certificate."
            } else {
                "The broker's certificate is issued by a private CA."
            }
        ),
        TlsFailure::NameMismatch { server_name, names } => {
            if names.is_empty() {
                format!(
                    "The certificate has no subject alternative names, so it is not valid for {server_name}. \
                     Reissue it with a SAN for every broker name clients use."
                )
            } else {
                format!(
                    "The certificate is valid for {}, not {server_name}. Connect using one of those \
                     names, or reissue the certificate with {server_name} as a SAN.",
                    names.join(", ")
                )
            }
        }
        TlsFailure::Expired { not_after } => format!(
            "The broker's certificate expired on {not_after}. Renew it (or check this machine's clock)."
        ),
        TlsFailure::NotYetValid { not_before } => format!(
            "The broker's certificate is only valid from {not_before}. Check this machine's clock."
        ),
        TlsFailure::ClientCertRequired => "The broker requires a client certificate (mTLS). Set \
             TLS.clientfile and TLS.clientkeyfile."
            .into(),
        TlsFailure::ClientCertRejected => {
            "The broker rejected the client certificate. Check that it \
             is signed by a CA the broker trusts (ssl.truststore) and has not expired."
                .into()
        }
        TlsFailure::NoCommonVersion => {
            "No common TLS version or cipher: kaf supports TLS 1.2 and 1.3. \
             The broker may only offer TLS 1.0/1.1; upgrade its ssl.enabled.protocols."
                .into()
        }
        TlsFailure::Other(_) => {
            "Check that the port uses TLS and the certificate settings (TLS.cafile, \
             TLS.clientfile, TLS.clientkeyfile)."
                .into()
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ApiFailure {
    /// We spoke plaintext and the port answered with TLS.
    TlsExpected,
    /// Connection closed without an answer.
    Closed,
    /// Connected but no answer.
    Timeout,
    /// Something answered that is not Kafka.
    NotKafka,
}

pub(crate) fn api_versions(f: ApiFailure, protocol: SecurityProtocol) -> String {
    match f {
        ApiFailure::TlsExpected => format!(
            "This port expects TLS. Set security-protocol {}.",
            if protocol.uses_sasl() { "SASL_SSL" } else { "SSL" }
        ),
        ApiFailure::Closed if protocol.uses_tls() => "The broker closed the connection right after the \
             TLS handshake. It may require a client certificate (TLS.clientfile, TLS.clientkeyfile), \
             or this is not a Kafka port."
            .into(),
        ApiFailure::Closed => "The broker closed the connection without answering. The port may require \
             TLS (try security-protocol SSL or SASL_SSL) or not be a Kafka port."
            .into(),
        ApiFailure::Timeout => "The port accepts connections but does not answer like a Kafka broker. \
             Is this the right port (not e.g. the Schema Registry, the REST proxy or a controller port)?"
            .into(),
        ApiFailure::NotKafka => "Something answered that does not speak the Kafka protocol. Check the \
             port: HTTP services such as the Schema Registry or the admin API often run nearby."
            .into(),
    }
}

/// The broker does not offer the configured mechanism.
pub(crate) fn sasl_mechanism(
    configured: &str,
    offered: &[String],
    provider: Option<Provider>,
) -> String {
    let mut h = if offered.is_empty() {
        format!("The broker does not accept {configured} and offers no SASL mechanisms.")
    } else {
        let suggestion = preferred(offered);
        format!(
            "The broker offers {} but kaf is configured for {configured}. Set SASL.mechanism: {suggestion}.",
            offered.join(", ")
        )
    };
    if let Some(note) = provider.map(provider_mechanisms) {
        h.push(' ');
        h.push_str(note);
    }
    h
}

fn provider_mechanisms(p: Provider) -> &'static str {
    match p {
        Provider::Confluent => "Confluent Cloud uses PLAIN with an API key and secret.",
        Provider::Redpanda => {
            "Redpanda Cloud uses SCRAM-SHA-256 (or SCRAM-SHA-512, matching the user)."
        }
        Provider::Msk => {
            "MSK offers one mechanism per port: SCRAM-SHA-512 on 9096, AWS_MSK_IAM on 9098."
        }
        Provider::EventHubs => {
            "Event Hubs uses PLAIN with username $ConnectionString and the connection string as password."
        }
    }
}

/// Strongest offered mechanism kaf supports.
fn preferred(offered: &[String]) -> &str {
    for m in [
        "SCRAM-SHA-512",
        "SCRAM-SHA-256",
        "AWS_MSK_IAM",
        "OAUTHBEARER",
        "PLAIN",
    ] {
        if offered.iter().any(|o| o.eq_ignore_ascii_case(m)) {
            return m;
        }
    }
    offered.first().map_or("PLAIN", String::as_str)
}

/// SASL is configured but the listener does not use it.
pub(crate) fn sasl_not_enabled(protocol: SecurityProtocol) -> String {
    format!(
        "This listener does not use SASL. Use security-protocol {} without a SASL section, \
         or the broker's SASL port.",
        if protocol.uses_tls() {
            "SSL"
        } else {
            "PLAINTEXT"
        }
    )
}

/// No SASL configured but the listener requires it.
pub(crate) fn sasl_required(offered: &[String], tls: bool) -> String {
    format!(
        "This listener requires SASL authentication ({}). Set security-protocol {} and a SASL \
         section with mechanism {}, username and password.",
        offered.join(", "),
        if tls { "SASL_SSL" } else { "SASL_PLAINTEXT" },
        preferred(offered)
    )
}

pub(crate) fn sasl_auth_failed(mechanism: &str, provider: Option<Provider>) -> String {
    let mut h = format!("Check SASL.username and SASL.password for {mechanism}.");
    match provider {
        Some(Provider::Confluent) => h.push_str(
            " Confluent Cloud needs a Kafka API key created for this cluster, not a Cloud API key.",
        ),
        Some(Provider::EventHubs) => h.push_str(
            " Event Hubs needs username $ConnectionString and the full connection string as password.",
        ),
        Some(Provider::Redpanda) => h.push_str(
            " Check the user exists (`rpk security user list`) and was created for this SCRAM mechanism.",
        ),
        _ if mechanism.starts_with("SCRAM") => h.push_str(
            " SCRAM credentials are per mechanism: a user created for SCRAM-SHA-512 cannot log in \
             with SCRAM-SHA-256 and vice versa.",
        ),
        _ => {}
    }
    h
}

/// A provider's token (`provider:NAME`) was rejected by the broker.
pub(crate) fn provider_token_rejected(
    provider: Option<&str>,
    platform: Option<Provider>,
) -> String {
    let name = provider.unwrap_or("NAME");
    let mut h = format!(
        "The broker rejected the token of provider {name}. Check its login with `kaf provider status {name}`."
    );
    if platform == Some(Provider::Redpanda) {
        h.push_str(
            " A Redpanda Cloud serverless cluster accepts tokens of its own organization only; rpk logins are renewed with `rpk cloud login`.",
        );
    }
    h
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ListenerFailure {
    Unresolvable,
    Refused,
    Timeout,
    Unreachable,
}

/// The bootstrap server works but a broker's advertised address does not:
/// the classic Docker / Kubernetes / cloud listener problem.
pub(crate) fn advertised(bootstrap: &Target, advertised_host: &str, f: ListenerFailure) -> String {
    let advertised_kind = host_kind(advertised_host);
    let bootstrap_kind = host_kind(&bootstrap.host);
    let intro = format!(
        "The bootstrap server answers, but brokers tell clients to connect to {advertised_host}, \
         which {} from here. Clients always use the advertised addresses after bootstrapping.",
        match f {
            ListenerFailure::Unresolvable => "does not resolve",
            ListenerFailure::Refused => "refuses connections",
            ListenerFailure::Timeout => "does not answer",
            ListenerFailure::Unreachable => "is unreachable",
        }
    );
    let fix = match advertised_kind {
        HostKind::SingleLabel if f == ListenerFailure::Unresolvable => format!(
            "{advertised_host} looks like a Docker container or compose service name. Add a listener \
             for host access and advertise it, e.g. KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://{}:{} \
             (Redpanda: --advertise-kafka-addr), or run kaf inside the Docker network.",
            if bootstrap_kind == HostKind::Loopback { "localhost" } else { bootstrap.host.as_str() },
            bootstrap.port
        ),
        HostKind::Kubernetes => "Brokers advertise in-cluster Kubernetes names; a single port-forward \
             is not enough. Use a tunnel to every broker (`via: k8s://CONTEXT/NAMESPACE`, RFC 0007) \
             or an external listener (Strimzi: type loadbalancer/nodeport/ingress; Redpanda: \
             external.enabled)."
            .into(),
        HostKind::Loopback if bootstrap_kind != HostKind::Loopback => format!(
            "Brokers advertise a loopback address. Set advertised.listeners to a name clients can \
             reach, e.g. {}:{}.",
            bootstrap.host, bootstrap.port
        ),
        HostKind::PrivateIp => "Brokers advertise private IP addresses. Connect from inside that \
             network (VPN, peering, bastion via `via: ssh://...`) or advertise public addresses."
            .into(),
        _ => "Fix advertised.listeners on the brokers (Redpanda: advertised_kafka_api) so the \
             addresses resolve and are reachable from clients, or connect from a network where they are."
            .into(),
    };
    format!("{intro} {fix}")
}

/// Hints for Kafka authorization error codes from the permission probes.
pub(crate) fn authorization(code: i16, what: &str) -> Option<String> {
    let resource = match code {
        29 => "Describe on the topics",
        30 => "Describe on the consumer groups",
        31 => "Describe on the cluster",
        _ => return None,
    };
    Some(format!(
        "The principal is not allowed to {what}. Ask an administrator for an ACL granting {resource} \
         (e.g. `kafka-acls --add --allow-principal User:NAME --operation Describe ...`)."
    ))
}

/// What went wrong talking to the Schema Registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RegistryFailure {
    Unauthorized {
        auth_configured: bool,
    },
    Forbidden,
    /// Something answered, but not like a Schema Registry.
    NotRegistry,
    Server(u16),
    Tls,
    Refused,
    Dns,
    Timeout,
    /// Plain HTTP to a TLS port, or the reverse.
    WrongScheme,
    Other,
}

pub(crate) fn classify_registry(
    e: &kaf_codec::registry::RegistryError,
    auth_configured: bool,
    url: &str,
) -> RegistryFailure {
    use kaf_codec::registry::RegistryError as E;
    match e {
        E::Api { status: 401, .. } => RegistryFailure::Unauthorized { auth_configured },
        E::Api { status: 403, .. } => RegistryFailure::Forbidden,
        E::Api { status: 404, .. } | E::InvalidResponse { .. } => RegistryFailure::NotRegistry,
        E::Api { status, .. } if *status >= 500 => RegistryFailure::Server(*status),
        E::Transport { message, .. } => {
            let m = message.to_ascii_lowercase();
            if [
                "certificate",
                "invalid peer",
                "unknownissuer",
                "notvalidforname",
                "handshake",
            ]
            .iter()
            .any(|k| m.contains(k))
            {
                RegistryFailure::Tls
            } else if m.contains("refused") {
                RegistryFailure::Refused
            } else if m.contains("dns") || m.contains("lookup") || m.contains("resolve") {
                RegistryFailure::Dns
            } else if m.contains("timed out") || m.contains("timeout") {
                RegistryFailure::Timeout
            } else if url.starts_with("http://")
                && ["closed", "reset", "eof", "incomplete"]
                    .iter()
                    .any(|k| m.contains(k))
            {
                RegistryFailure::WrongScheme
            } else {
                RegistryFailure::Other
            }
        }
        _ => RegistryFailure::Other,
    }
}

pub(crate) fn registry(f: RegistryFailure, url: &str) -> String {
    match f {
        RegistryFailure::Unauthorized {
            auth_configured: false,
        } => "The registry requires authentication. Add schema-registry-credentials (username and \
              password) to the cluster. Confluent Cloud uses a Schema Registry API key, not the \
              Kafka API key; Redpanda uses the same users as Kafka."
            .into(),
        RegistryFailure::Unauthorized {
            auth_configured: true,
        } => "The registry rejected the credentials. Check schema-registry-credentials. Confluent \
              Cloud needs a Schema Registry API key and secret (created for the registry's \
              environment), not the Kafka API key; Redpanda uses the Kafka SASL users."
            .into(),
        RegistryFailure::Forbidden => "The credentials are valid but not allowed to read the \
              registry. Ask for a role or ACL granting subject read access (Confluent Cloud: \
              ResourceOwner or DeveloperRead on the Subject resources)."
            .into(),
        RegistryFailure::NotRegistry => format!(
            "{url} answers but does not look like a Schema Registry. schema-registry-url is the \
             base URL without a path (no /subjects suffix); registries listen on 8081 by default, \
             the Kafka REST proxy on 8082."
        ),
        RegistryFailure::Server(status) => format!(
            "The registry answered HTTP {status}. It is up but unhealthy: check its logs, and that \
             it can reach its Kafka cluster (the _schemas topic)."
        ),
        RegistryFailure::Tls => {
            "TLS to the registry failed. Set schema-registry.tls.cafile to the \
             CA that signed its certificate (PEM), or use the right scheme in schema-registry-url. \
             For testing only, schema-registry.tls.insecure: true skips verification."
                .into()
        }
        RegistryFailure::Refused => format!(
            "Nothing is listening at {url}. Is the registry running, and is this its HTTP port \
             (default 8081)?"
        ),
        RegistryFailure::Dns => format!(
            "The host of {url} does not resolve from here. In Docker or Kubernetes, use a published \
             address or a tunnel (`via`)."
        ),
        RegistryFailure::Timeout => format!(
            "No answer from {url}: a firewall or private network may be dropping the connection."
        ),
        RegistryFailure::WrongScheme => format!(
            "The connection was closed without an HTTP answer. {url} may be an HTTPS port; try an \
             https:// URL."
        ),
        RegistryFailure::Other => {
            format!("Check schema-registry-url ({url}) and that the registry is running.")
        }
    }
}

/// The broker-oriented DNS/TCP/TLS hints, reworded for the registry.
pub(crate) fn for_registry(hint: &str) -> String {
    hint.replace("TLS.cafile", "schema-registry.tls.cafile")
        .replace("TLS.clientfile", "schema-registry.tls.clientfile")
        .replace("TLS.clientkeyfile", "schema-registry.tls.clientkeyfile")
        .replace(
            "`TLS: {insecure: true}`",
            "`schema-registry.tls.insecure: true`",
        )
        .replace(
            "security-protocol PLAINTEXT or the broker's TLS port",
            "an http:// schema-registry-url",
        )
        .replace(
            "security-protocol SASL_PLAINTEXT or the broker's TLS port",
            "an http:// schema-registry-url",
        )
        .replace("the broker", "the registry")
        .replace("Is the broker running", "Is the registry running")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(s: &str) -> Target {
        Target::parse(s).unwrap()
    }

    #[test]
    fn rejected_provider_tokens_name_the_way_out() {
        let h = provider_token_rejected(Some("acme"), Some(Provider::Redpanda));
        assert!(
            h.contains("kaf provider status acme") && h.contains("serverless"),
            "{h}"
        );
        assert!(!provider_token_rejected(Some("acme"), None).contains("serverless"));
    }

    #[test]
    fn dns_hints_depend_on_the_name() {
        assert!(dns("kafka-0.kafka.svc.cluster.local", None).contains("via: k8s://"));
        assert!(dns("kafka", None).contains("Docker"));
        let h = dns(
            "pkc-x.eu-west-1.aws.confluent.cloud",
            Some(Provider::Confluent),
        );
        assert!(
            h.contains("nslookup") && h.contains("Confluent Cloud"),
            "{h}"
        );
    }

    #[test]
    fn tcp_hints() {
        let local = target("localhost:9999");
        assert!(tcp(TcpFailure::Refused, &local, None).contains("docker ps"));
        assert!(tcp(TcpFailure::Timeout, &target("10.0.0.1:9092"), None).contains("firewall"));
        let msk = target("b-1.x.kafka.eu-west-1.amazonaws.com:9093");
        assert!(tcp(TcpFailure::Refused, &msk, Some(Provider::Msk)).contains("9098 IAM"));
        assert!(tcp(TcpFailure::Refused, &target("host"), None).contains("9092 was assumed"));
    }

    #[test]
    fn tls_against_plaintext_port() {
        let h = tls(&TlsFailure::PlaintextPort, SecurityProtocol::Ssl);
        assert!(h.contains("security-protocol PLAINTEXT"), "{h}");
        let h = tls(&TlsFailure::PlaintextPort, SecurityProtocol::SaslSsl);
        assert!(h.contains("SASL_PLAINTEXT"), "{h}");
    }

    #[test]
    fn tls_certificate_hints() {
        let h = tls(
            &TlsFailure::UnknownIssuer {
                ca_file: None,
                self_signed: true,
            },
            SecurityProtocol::Ssl,
        );
        assert!(h.contains("self-signed") && h.contains("TLS.cafile") && h.contains("insecure"));
        let h = tls(
            &TlsFailure::UnknownIssuer {
                ca_file: Some("/etc/ca.pem".into()),
                self_signed: false,
            },
            SecurityProtocol::Ssl,
        );
        assert!(h.contains("/etc/ca.pem"), "{h}");
        let h = tls(
            &TlsFailure::NameMismatch {
                server_name: "1.2.3.4".into(),
                names: vec!["broker.example.com".into()],
            },
            SecurityProtocol::Ssl,
        );
        assert!(
            h.contains("valid for broker.example.com, not 1.2.3.4"),
            "{h}"
        );
        assert!(tls(&TlsFailure::ClientCertRequired, SecurityProtocol::Ssl).contains("clientfile"));
    }

    #[test]
    fn plaintext_against_tls_port() {
        let h = api_versions(ApiFailure::TlsExpected, SecurityProtocol::Plaintext);
        assert!(h.contains("security-protocol SSL"), "{h}");
        let h = api_versions(ApiFailure::TlsExpected, SecurityProtocol::SaslPlaintext);
        assert!(h.contains("SASL_SSL"), "{h}");
    }

    #[test]
    fn mechanism_mismatch_names_what_the_broker_offers() {
        let offered = vec!["PLAIN".to_string()];
        let h = sasl_mechanism("SCRAM-SHA-256", &offered, None);
        assert!(
            h.contains("offers PLAIN but kaf is configured for SCRAM-SHA-256")
                && h.contains("SASL.mechanism: PLAIN"),
            "{h}"
        );
        let offered = vec!["PLAIN".into(), "SCRAM-SHA-512".into()];
        assert!(
            sasl_mechanism("SCRAM-SHA-256", &offered, None).contains("mechanism: SCRAM-SHA-512")
        );
        let h = sasl_mechanism("PLAIN", &["SCRAM-SHA-256".into()], Some(Provider::Redpanda));
        assert!(h.contains("Redpanda Cloud uses SCRAM-SHA-256"), "{h}");
    }

    #[test]
    fn sasl_listener_mismatch() {
        assert!(sasl_not_enabled(SecurityProtocol::SaslPlaintext).contains("PLAINTEXT"));
        assert!(sasl_not_enabled(SecurityProtocol::SaslSsl).contains("protocol SSL"));
        let h = sasl_required(&["SCRAM-SHA-256".into()], true);
        assert!(h.contains("SASL_SSL") && h.contains("SCRAM-SHA-256"), "{h}");
    }

    #[test]
    fn auth_failure_hints() {
        assert!(sasl_auth_failed("PLAIN", Some(Provider::Confluent)).contains("Kafka API key"));
        assert!(sasl_auth_failed("SCRAM-SHA-256", None).contains("per mechanism"));
        assert!(sasl_auth_failed("PLAIN", Some(Provider::EventHubs)).contains("$ConnectionString"));
    }

    #[test]
    fn advertised_listener_hints() {
        let local = target("localhost:9092");
        let h = advertised(&local, "kafka", ListenerFailure::Unresolvable);
        assert!(
            h.contains("Docker") && h.contains("PLAINTEXT://localhost:9092"),
            "{h}"
        );
        let h = advertised(
            &local,
            "kafka-0.kafka-headless.kafka.svc.cluster.local",
            ListenerFailure::Unresolvable,
        );
        assert!(h.contains("k8s://"), "{h}");
        let remote = target("broker.example.com:9092");
        assert!(advertised(&remote, "localhost", ListenerFailure::Refused).contains("loopback"));
        assert!(advertised(&remote, "10.0.3.4", ListenerFailure::Timeout).contains("private IP"));
    }

    #[test]
    fn registry_failures_are_classified() {
        use kaf_codec::registry::RegistryError as E;
        let api = |status| E::Api {
            status,
            code: None,
            message: String::new(),
            url: String::new(),
        };
        let transport = |m: &str| E::Transport {
            url: "http://sr:8081".into(),
            message: m.into(),
        };
        assert_eq!(
            classify_registry(&api(401), false, ""),
            RegistryFailure::Unauthorized {
                auth_configured: false
            }
        );
        assert_eq!(
            classify_registry(&api(403), true, ""),
            RegistryFailure::Forbidden
        );
        assert_eq!(
            classify_registry(&api(404), true, ""),
            RegistryFailure::NotRegistry
        );
        assert_eq!(
            classify_registry(&api(503), true, ""),
            RegistryFailure::Server(503)
        );
        let c = |m: &str, url: &str| classify_registry(&transport(m), false, url);
        assert_eq!(
            c(
                "error sending request: Connection refused (os error 111)",
                "http://x"
            ),
            RegistryFailure::Refused
        );
        assert_eq!(
            c("dns error: failed to lookup address", "http://x"),
            RegistryFailure::Dns
        );
        assert_eq!(
            c("invalid peer certificate: UnknownIssuer", "https://x"),
            RegistryFailure::Tls
        );
        assert_eq!(
            c("operation timed out", "http://x"),
            RegistryFailure::Timeout
        );
        assert_eq!(
            c("connection closed before message completed", "http://x"),
            RegistryFailure::WrongScheme
        );
        assert_eq!(
            c("connection closed before message completed", "https://x"),
            RegistryFailure::Other
        );
    }

    #[test]
    fn registry_hints() {
        let h = registry(
            RegistryFailure::Unauthorized {
                auth_configured: false,
            },
            "http://sr",
        );
        assert!(
            h.contains("schema-registry-credentials") && h.contains("requires authentication"),
            "{h}"
        );
        let h = registry(
            RegistryFailure::Unauthorized {
                auth_configured: true,
            },
            "http://sr",
        );
        assert!(
            h.contains("rejected") && h.contains("Schema Registry API key"),
            "{h}"
        );
        assert!(
            registry(RegistryFailure::NotRegistry, "http://sr").contains("no /subjects suffix")
        );
        assert!(registry(RegistryFailure::WrongScheme, "http://sr").contains("https://"));
        let h = for_registry(&tls(
            &TlsFailure::UnknownIssuer {
                ca_file: None,
                self_signed: true,
            },
            SecurityProtocol::Ssl,
        ));
        assert!(
            h.contains("schema-registry.tls.cafile") && !h.contains("TLS.cafile"),
            "{h}"
        );
        let h = for_registry(&tls(&TlsFailure::PlaintextPort, SecurityProtocol::Ssl));
        assert!(h.contains("http:// schema-registry-url"), "{h}");
        let h = for_registry(&tcp(TcpFailure::Refused, &target("localhost:8081"), None));
        assert!(h.contains("Is the registry running"), "{h}");
    }

    #[test]
    fn authorization_hints() {
        assert!(
            authorization(29, "describe topics")
                .unwrap()
                .contains("Describe on the topics")
        );
        assert!(authorization(3, "x").is_none());
    }
}
