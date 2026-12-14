//! Config entries for Kafka clusters discovered in Kubernetes (RFC 0007):
//! shared by `kaf config add k8s`, the wizard and the `kubectl kaf` plugin.
//!
//! Entries hold `k8s-secret:` references, never secret values; the secrets are
//! read at connect time through the cluster's `via` tunnel.

use kaf_k8s::{Auth, DiscoveredCluster, KafkaUser, Listener, SecretKeyRef};

use crate::config::{Cluster, Credentials as SrCredentials, Sasl, SchemaRegistry, Tls};

/// Why no config entry could be built.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct EntryError(pub String);

/// Which credentials the entry uses.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Credentials {
    /// The only matching Kafka user of the cluster, if there is exactly one.
    #[default]
    Auto,
    /// A Kafka user resource (Strimzi KafkaUser, Redpanda User) by name.
    User(String),
    /// Explicit SASL credentials (secret references allowed).
    Password { username: String, password: String },
}

/// A config entry plus things the user should be told.
#[derive(Debug)]
pub struct Entry {
    pub cluster: Cluster,
    /// Non-fatal remarks, e.g. "authentication is unknown; assuming none".
    pub notes: Vec<String>,
}

/// The listener called `name`, or the preferred one (internal first, then
/// credentials kaf can configure from secrets).
pub fn select_listener<'a>(
    d: &'a DiscoveredCluster,
    name: Option<&str>,
) -> Result<&'a Listener, EntryError> {
    match name {
        Some(n) => d.listeners.iter().find(|l| l.name == n).ok_or_else(|| {
            EntryError(format!(
                "{} has no listener {n:?}; listeners: {}",
                d.config_name(),
                list(d.listeners.iter().map(|l| l.name.as_str()))
            ))
        }),
        None => d
            .preferred_listener()
            .ok_or_else(|| EntryError(format!("{} has no listeners", d.config_name()))),
    }
}

/// Builds the config entry for `listener` of `d`, tunneled through
/// `k8s://<kube_context>/<namespace>`. `name` defaults to `k8s/<ns>/<cluster>`.
pub fn cluster_entry(
    d: &DiscoveredCluster,
    listener: &Listener,
    kube_context: &str,
    name: Option<&str>,
    creds: &Credentials,
) -> Result<Entry, EntryError> {
    let mut notes = Vec::new();
    let auth = auth_for(d, listener, creds, &mut notes)?;
    let mut tls = listener.tls.then(|| Tls {
        cafile: listener
            .ca
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_default(),
        ..Default::default()
    });
    let mut sasl = None;
    match auth {
        Chosen::None => {}
        Chosen::Sasl {
            mechanism,
            username,
            password,
        } => {
            sasl = Some(Sasl {
                mechanism: mechanism.into(),
                username,
                password,
                ..Default::default()
            });
        }
        Chosen::Mtls { cert, key } => {
            let t = tls.get_or_insert_with(Tls::default);
            t.clientfile = cert.to_string();
            t.clientkeyfile = key.to_string();
        }
    }

    // Credentials given for a listener of unknown authentication make it a
    // SASL listener; the protocol must say so or the entry is rejected.
    let security_protocol = match (&sasl, listener.tls) {
        (Some(_), true) => "SASL_SSL",
        (Some(_), false) => "SASL_PLAINTEXT",
        (None, _) => listener.security_protocol(),
    };
    let mut cluster = Cluster {
        name: name.map_or_else(|| d.config_name(), str::to_string),
        brokers: vec![listener.bootstrap.clone()],
        via: Some(format!("k8s://{kube_context}/{}", d.namespace)),
        security_protocol: security_protocol.to_string(),
        sasl,
        tls,
        ..Default::default()
    };

    if let Some(url) = &d.schema_registry {
        cluster.schema_registry_url = url.clone();
        // Redpanda's Schema Registry uses the Kafka users (RFC 0002).
        if d.source == kaf_k8s::Source::Redpanda
            && let Some(s) = &cluster.sasl
        {
            cluster.schema_registry_credentials = Some(SrCredentials {
                username: s.username.clone(),
                password: s.password.clone(),
            });
        }
        if let Some(ca) = &d.schema_registry_ca {
            cluster.schema_registry = Some(SchemaRegistry {
                tls: Some(Tls {
                    cafile: ca.to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
    }
    Ok(Entry { cluster, notes })
}

enum Chosen {
    None,
    Sasl {
        mechanism: &'static str,
        username: String,
        password: String,
    },
    Mtls {
        cert: SecretKeyRef,
        key: SecretKeyRef,
    },
}

fn auth_for(
    d: &DiscoveredCluster,
    l: &Listener,
    creds: &Credentials,
    notes: &mut Vec<String>,
) -> Result<Chosen, EntryError> {
    let mechanism = match &l.auth {
        Auth::None => return Ok(Chosen::None),
        Auth::Unknown => {
            if !matches!(creds, Credentials::Password { .. }) {
                notes.push(format!(
                    "authentication of {} is unknown; assuming none (pass --username/--password for SASL/PLAIN)",
                    d.config_name()
                ));
                return Ok(Chosen::None);
            }
            "PLAIN"
        }
        Auth::Tls => return mtls(d, l, creds),
        other => other.sasl_mechanism().ok_or_else(|| {
            EntryError(format!(
                "listener {:?} uses {other} authentication, which kaf doesn't support yet; choose another listener ({})",
                l.name,
                list(d.listeners.iter().map(|l| format!("{} ({})", l.name, l.auth)))
            ))
        })?,
    };
    let (username, password) = match creds {
        Credentials::Password { username, password } => (username.clone(), password.clone()),
        Credentials::User(user) => {
            let u = find_user(d, user)?;
            let p = u.password.as_ref().ok_or_else(|| {
                EntryError(format!(
                    "user {user:?} authenticates with {}, not a password",
                    u.auth
                ))
            })?;
            (u.username.clone(), p.to_string())
        }
        Credentials::Auto => {
            let usable: Vec<&KafkaUser> = d
                .users
                .iter()
                .filter(|u| u.password.is_some() && u.auth.sasl_mechanism() == Some(mechanism))
                .collect();
            match usable.as_slice() {
                [only] => (
                    only.username.clone(),
                    only.password
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default(),
                ),
                [] => {
                    return Err(EntryError(format!(
                        "listener {:?} needs {mechanism} credentials and no matching users were found; pass a username and password (e.g. k8s-secret:{}/NAME#password)",
                        l.name, d.namespace
                    )));
                }
                many => {
                    return Err(EntryError(format!(
                        "listener {:?} needs {mechanism} credentials; pick a user: {}",
                        l.name,
                        list(many.iter().map(|u| u.name.as_str()))
                    )));
                }
            }
        }
    };
    Ok(Chosen::Sasl {
        mechanism,
        username,
        password,
    })
}

fn mtls(d: &DiscoveredCluster, l: &Listener, creds: &Credentials) -> Result<Chosen, EntryError> {
    let user = match creds {
        Credentials::User(name) => find_user(d, name)?,
        Credentials::Password { .. } => {
            return Err(EntryError(format!(
                "listener {:?} uses mutual TLS; pick a Kafka user (its certificate is read from its Secret) instead of a password",
                l.name
            )));
        }
        Credentials::Auto => {
            let usable: Vec<&KafkaUser> = d
                .users
                .iter()
                .filter(|u| u.certificate.is_some() && u.key.is_some())
                .collect();
            match usable.as_slice() {
                [only] => *only,
                [] => {
                    return Err(EntryError(format!(
                        "listener {:?} uses mutual TLS and no user with a certificate was found",
                        l.name
                    )));
                }
                many => {
                    return Err(EntryError(format!(
                        "listener {:?} uses mutual TLS; pick a user: {}",
                        l.name,
                        list(many.iter().map(|u| u.name.as_str()))
                    )));
                }
            }
        }
    };
    match (&user.certificate, &user.key) {
        (Some(cert), Some(key)) => Ok(Chosen::Mtls {
            cert: cert.clone(),
            key: key.clone(),
        }),
        _ => Err(EntryError(format!(
            "user {:?} authenticates with {}, not a client certificate",
            user.name, user.auth
        ))),
    }
}

/// What an import with [`Credentials::Auto`] lacks on listener `l`: a
/// password when no user fits, a choice when several do. `None` when Auto
/// works, or when nothing the user types could fix it (e.g. mTLS without a
/// user that has a certificate).
pub(crate) fn missing_credentials(
    d: &DiscoveredCluster,
    l: &Listener,
) -> Option<crate::provider::Missing> {
    use crate::provider::Missing;
    let names = |users: Vec<&KafkaUser>| users.iter().map(|u| u.name.clone()).collect();
    match &l.auth {
        Auth::None | Auth::Unknown => None,
        Auth::Tls => {
            let usable: Vec<&KafkaUser> = d
                .users
                .iter()
                .filter(|u| u.certificate.is_some() && u.key.is_some())
                .collect();
            (usable.len() > 1).then(|| Missing::User {
                users: names(usable),
            })
        }
        other => {
            let mechanism = other.sasl_mechanism()?;
            let usable: Vec<&KafkaUser> = d
                .users
                .iter()
                .filter(|u| u.password.is_some() && u.auth.sasl_mechanism() == Some(mechanism))
                .collect();
            match usable.len() {
                0 => Some(Missing::Password {
                    mechanism: mechanism.to_string(),
                }),
                1 => None,
                _ => Some(Missing::User {
                    users: names(usable),
                }),
            }
        }
    }
}

fn find_user<'a>(d: &'a DiscoveredCluster, name: &str) -> Result<&'a KafkaUser, EntryError> {
    d.users.iter().find(|u| u.name == name).ok_or_else(|| {
        EntryError(format!(
            "{} has no user {name:?}; users: {}",
            d.config_name(),
            list(d.users.iter().map(|u| u.name.as_str()))
        ))
    })
}

fn list<S: AsRef<str>>(items: impl Iterator<Item = S>) -> String {
    let v: Vec<String> = items.map(|s| s.as_ref().to_string()).collect();
    if v.is_empty() {
        "none".into()
    } else {
        v.join(", ")
    }
}

/// What a freshly built entry needs from the cluster beyond the tunnel:
/// `get` on each referenced Secret.
pub fn secret_refs(cluster: &Cluster) -> Vec<SecretKeyRef> {
    let mut values: Vec<&str> = Vec::new();
    if let Some(s) = &cluster.sasl {
        values.push(&s.password);
    }
    if let Some(t) = &cluster.tls {
        values.extend([&t.cafile, &t.clientfile, &t.clientkeyfile].map(String::as_str));
    }
    if let Some(c) = &cluster.schema_registry_credentials {
        values.push(&c.password);
    }
    if let Some(t) = cluster
        .schema_registry
        .as_ref()
        .and_then(|s| s.tls.as_ref())
    {
        values.push(&t.cafile);
    }
    let mut refs: Vec<SecretKeyRef> = values
        .into_iter()
        .filter(|v| v.starts_with(SecretKeyRef::PREFIX))
        .filter_map(|v| v.parse().ok())
        .collect();
    refs.sort_by_key(ToString::to_string);
    refs.dedup();
    refs
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaf_k8s::Source;

    fn listener(name: &str, tls: bool, auth: Auth) -> Listener {
        Listener {
            name: name.into(),
            bootstrap: "my-cluster-kafka-bootstrap.kafka.svc:9093".into(),
            tls,
            auth,
            external: false,
            ca: tls.then(|| SecretKeyRef::new("kafka", "my-cluster-cluster-ca-cert", "ca.crt")),
        }
    }

    fn user(name: &str, auth: Auth) -> KafkaUser {
        let scram = matches!(auth, Auth::ScramSha512);
        let tls = auth == Auth::Tls;
        KafkaUser {
            name: name.into(),
            username: name.into(),
            password: scram.then(|| SecretKeyRef::new("kafka", name, "password")),
            certificate: tls.then(|| SecretKeyRef::new("kafka", name, "user.crt")),
            key: tls.then(|| SecretKeyRef::new("kafka", name, "user.key")),
            auth,
        }
    }

    fn cluster(listeners: Vec<Listener>, users: Vec<KafkaUser>) -> DiscoveredCluster {
        DiscoveredCluster {
            namespace: "kafka".into(),
            name: "my-cluster".into(),
            source: Source::Strimzi,
            ready: Some(true),
            listeners,
            schema_registry: None,
            schema_registry_ca: None,
            users,
        }
    }

    #[test]
    fn scram_listener_uses_the_only_matching_user() {
        let d = cluster(
            vec![listener("tls", true, Auth::ScramSha512)],
            vec![user("app", Auth::ScramSha512), user("cert", Auth::Tls)],
        );
        let l = select_listener(&d, None).unwrap();
        let e = cluster_entry(&d, l, "prod-eu", None, &Credentials::Auto).unwrap();
        let c = e.cluster;
        assert_eq!(c.name, "k8s/kafka/my-cluster");
        assert_eq!(c.via.as_deref(), Some("k8s://prod-eu/kafka"));
        assert_eq!(c.security_protocol, "SASL_SSL");
        let s = c.sasl.unwrap();
        assert_eq!(
            (
                s.mechanism.as_str(),
                s.username.as_str(),
                s.password.as_str()
            ),
            ("SCRAM-SHA-512", "app", "k8s-secret:kafka/app#password")
        );
        assert_eq!(
            c.tls.unwrap().cafile,
            "k8s-secret:kafka/my-cluster-cluster-ca-cert#ca.crt"
        );
        assert!(e.notes.is_empty());
    }

    #[test]
    fn several_users_need_a_choice() {
        let d = cluster(
            vec![listener("tls", true, Auth::ScramSha512)],
            vec![user("a", Auth::ScramSha512), user("b", Auth::ScramSha512)],
        );
        let l = &d.listeners[0];
        let err = cluster_entry(&d, l, "c", None, &Credentials::Auto).unwrap_err();
        assert!(err.0.contains("pick a user: a, b"), "{err}");
        let e = cluster_entry(&d, l, "c", None, &Credentials::User("b".into())).unwrap();
        assert_eq!(e.cluster.sasl.unwrap().username, "b");
        let err = cluster_entry(&d, l, "c", None, &Credentials::User("zzz".into())).unwrap_err();
        assert!(err.0.contains("no user \"zzz\""), "{err}");
    }

    #[test]
    fn mutual_tls_reads_the_user_certificate_from_its_secret() {
        let d = cluster(
            vec![listener("mtls", true, Auth::Tls)],
            vec![user("app", Auth::ScramSha512), user("cert", Auth::Tls)],
        );
        let c = cluster_entry(&d, &d.listeners[0], "c", Some("mine"), &Credentials::Auto)
            .unwrap()
            .cluster;
        assert_eq!(c.name, "mine");
        assert_eq!(c.security_protocol, "SSL");
        assert!(c.sasl.is_none());
        let t = c.tls.unwrap();
        assert_eq!(t.clientfile, "k8s-secret:kafka/cert#user.crt");
        assert_eq!(t.clientkeyfile, "k8s-secret:kafka/cert#user.key");
        let err = cluster_entry(
            &d,
            &d.listeners[0],
            "c",
            None,
            &Credentials::Password {
                username: "u".into(),
                password: "p".into(),
            },
        )
        .unwrap_err();
        assert!(err.0.contains("mutual TLS"), "{err}");
    }

    #[test]
    fn unknown_auth_is_assumed_none_unless_credentials_are_given() {
        let d = cluster(vec![listener("plain", false, Auth::Unknown)], vec![]);
        let l = &d.listeners[0];
        let e = cluster_entry(&d, l, "c", None, &Credentials::Auto).unwrap();
        assert!(e.cluster.sasl.is_none());
        assert_eq!(e.cluster.security_protocol, "PLAINTEXT");
        assert_eq!(e.notes.len(), 1);
        let creds = Credentials::Password {
            username: "u".into(),
            password: "env:PW".into(),
        };
        let e = cluster_entry(&d, l, "c", None, &creds).unwrap();
        assert_eq!(e.cluster.security_protocol, "SASL_PLAINTEXT");
        assert_eq!(e.cluster.sasl.unwrap().mechanism, "PLAIN");
    }

    #[test]
    fn credentials_on_unknown_auth_tls_listener_make_sasl_ssl_entries_the_profile_accepts() {
        use crate::config::Config;
        use crate::profile::{Overrides, Profile};
        for (tls, protocol) in [(true, "SASL_SSL"), (false, "SASL_PLAINTEXT")] {
            let d = cluster(vec![listener("l", tls, Auth::Unknown)], vec![]);
            let creds = Credentials::Password {
                username: "u".into(),
                password: "p".into(),
            };
            let c = cluster_entry(&d, &d.listeners[0], "c", None, &creds)
                .unwrap()
                .cluster;
            assert_eq!(c.security_protocol, protocol);
            // The entry is valid: SASL and the protocol agree.
            let config = Config {
                current_cluster: c.name.clone(),
                clusters: vec![c],
                ..Default::default()
            };
            Profile::select(&config, &Overrides::default())
                .unwrap()
                .validate()
                .unwrap();
        }
    }

    #[test]
    fn schema_registry_is_configured_with_tls_and_redpanda_credentials() {
        let mut d = cluster(
            vec![listener("internal", true, Auth::ScramSha512)],
            vec![user("app", Auth::ScramSha512)],
        );
        d.source = Source::Redpanda;
        d.schema_registry = Some("https://redpanda.redpanda.svc.cluster.local:8081".into());
        d.schema_registry_ca = Some(SecretKeyRef::new("kafka", "rp-cert", "ca.crt"));
        let c = cluster_entry(&d, &d.listeners[0], "c", None, &Credentials::Auto)
            .unwrap()
            .cluster;
        assert_eq!(
            c.schema_registry_url,
            "https://redpanda.redpanda.svc.cluster.local:8081"
        );
        let sr = c.schema_registry_credentials.unwrap();
        assert_eq!(
            (sr.username.as_str(), sr.password.as_str()),
            ("app", "k8s-secret:kafka/app#password")
        );
        assert_eq!(
            c.schema_registry.unwrap().tls.unwrap().cafile,
            "k8s-secret:kafka/rp-cert#ca.crt"
        );
        // Every referenced secret is listed, once, for the RBAC check.
        let refs = secret_refs(
            &cluster_entry(&d, &d.listeners[0], "c", None, &Credentials::Auto)
                .unwrap()
                .cluster,
        );
        let refs: Vec<String> = refs.iter().map(ToString::to_string).collect();
        assert_eq!(
            refs,
            [
                "k8s-secret:kafka/app#password",
                "k8s-secret:kafka/my-cluster-cluster-ca-cert#ca.crt",
                "k8s-secret:kafka/rp-cert#ca.crt"
            ]
        );
    }

    #[test]
    fn explicit_listener_must_exist() {
        let d = cluster(vec![listener("tls", true, Auth::None)], vec![]);
        let err = select_listener(&d, Some("nope")).unwrap_err();
        assert!(err.0.contains("listeners: tls"), "{err}");
    }
}
