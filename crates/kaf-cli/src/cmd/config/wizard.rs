//! `kaf config add` without arguments: the interactive onboarding wizard.

use std::io::IsTerminal;

use anyhow::bail;
use inquire::validator::Validation;
use inquire::{Confirm, InquireError, Password, PasswordDisplayMode, Select, Text};
use kaf_core::config::{Aws, Cluster, Credentials, Sasl, Tls};
use kaf_core::onboarding::{
    self, ConfluentInput, Imported, MskAuth, MskInput, Provider, RedpandaInput,
};

use kaf_core::sr_probe::{self, DetectedAuth};

use super::add::{self, AddCommon};
use crate::Ctx;

const LOCAL: &str = "Local / self-hosted (no auth)";
const CONFLUENT: &str = "Confluent Cloud";
const REDPANDA: &str = "Redpanda Cloud";
const MSK: &str = "Amazon MSK";
const EVENTHUBS: &str = "Azure Event Hubs";
const KUBERNETES: &str = "Kubernetes (Strimzi, Redpanda, Confluent, any Kafka Service)";
const GENERIC: &str = "Other (SASL, TLS, OAuth, mTLS)";

pub async fn run(ctx: &mut Ctx, common: &AddCommon) -> anyhow::Result<()> {
    if !std::io::stdin().is_terminal() || !std::io::stderr().is_terminal() {
        bail!(
            "`kaf config add` asks questions and needs a terminal; in scripts use \
             `kaf config add confluent|redpanda|msk|eventhubs|generic NAME ...` (see --help)"
        );
    }
    let asked = async {
        let (mut cluster, warnings) = ask(ctx).await?;
        offer_registry(&mut cluster, common).await?;
        anyhow::Ok((cluster, warnings))
    };
    match asked.await {
        Ok((cluster, warnings)) => {
            // The user confirmed overwriting in the name prompt; the Schema
            // Registry was already probed (and asked about) above.
            let common = AddCommon {
                force: true,
                no_sr_probe: true,
                ..common.clone()
            };
            add::add(ctx, cluster, &common, &warnings, true).await
        }
        Err(e) => match e.downcast_ref::<InquireError>() {
            Some(InquireError::OperationCanceled | InquireError::OperationInterrupted) => {
                eprintln!("Cancelled; nothing was changed.");
                Ok(())
            }
            _ => Err(e),
        },
    }
}

/// When the user gave no Schema Registry, looks for one next to the brokers
/// and asks whether to use it (default yes).
async fn offer_registry(cluster: &mut Cluster, common: &AddCommon) -> anyhow::Result<()> {
    if common.no_sr_probe || sr_probe::skip_reason(cluster).is_some() {
        return Ok(());
    }
    eprintln!("Looking for a Schema Registry...");
    let Some(found) = sr_probe::detect(cluster, &add::probe_options()).await else {
        return Ok(());
    };
    let question = match found.auth {
        DetectedAuth::None => format!("Found a Schema Registry at {}. Use it?", found.url),
        DetectedAuth::Required => {
            format!(
                "Found a Schema Registry at {} that needs credentials (add them later with `kaf config edit`). Use it?",
                found.url
            )
        }
    };
    if Confirm::new(&question).with_default(true).prompt()? {
        found.apply(cluster);
    }
    Ok(())
}

async fn ask(ctx: &Ctx) -> anyhow::Result<(Cluster, Vec<String>)> {
    let kind = Select::new(
        "Where is your cluster?",
        vec![
            LOCAL, KUBERNETES, CONFLUENT, REDPANDA, MSK, EVENTHUBS, GENERIC,
        ],
    )
    .prompt()?;
    if kind == KUBERNETES {
        return kubernetes(ctx).await;
    }
    let default_name = match kind {
        LOCAL => "local",
        CONFLUENT => "confluent",
        REDPANDA => "redpanda",
        MSK => "msk",
        EVENTHUBS => "eventhubs",
        _ => "kafka",
    };
    let name = ask_name(ctx, default_name)?;
    let mut warnings = Vec::new();
    let cluster = match kind {
        LOCAL => {
            let brokers = brokers("Bootstrap servers", Some("localhost:9092"))?;
            Cluster {
                name: name.clone(),
                brokers,
                schema_registry_url: optional("Schema Registry URL (optional)")?
                    .unwrap_or_default(),
                ..Default::default()
            }
        }
        CONFLUENT => confluent(&name, &mut warnings)?,
        REDPANDA => {
            let bootstrap = brokers("Bootstrap server (seed broker)", None)?;
            let user = required("SASL user")?;
            let password = secret("SASL password")?;
            let mechanism =
                Select::new("SASL mechanism", vec!["SCRAM-SHA-256", "SCRAM-SHA-512"]).prompt()?;
            let sr_url = optional("Schema Registry URL (optional; uses the same user)")?;
            onboarding::redpanda(
                &name,
                RedpandaInput {
                    bootstrap,
                    user,
                    password,
                    mechanism: Some(mechanism.into()),
                    sr_url,
                },
            )?
        }
        MSK => msk(&name, &mut warnings)?,
        EVENTHUBS => {
            let conn = Password::new("Connection string (Endpoint=sb://...)")
                .with_display_mode(PasswordDisplayMode::Masked)
                .without_confirmation()
                .with_help_message(
                    "Event Hubs namespace → Shared access policies → Connection string–primary key",
                )
                .with_validator(|s: &str| {
                    Ok(match onboarding::eventhubs("x", s) {
                        Ok(_) => Validation::Valid,
                        Err(e) => Validation::Invalid(e.to_string().into()),
                    })
                })
                .prompt()?;
            onboarding::eventhubs(&name, &conn)?
        }
        _ => generic(&name)?,
    };
    Ok((cluster, warnings))
}

fn ask_name(ctx: &Ctx, default: &str) -> anyhow::Result<String> {
    loop {
        let name = Text::new("Name for this cluster")
            .with_default(default)
            .with_validator(|s: &str| {
                Ok(if s.trim().is_empty() {
                    Validation::Invalid("a name is required".into())
                } else {
                    Validation::Valid
                })
            })
            .prompt()?
            .trim()
            .to_string();
        if ctx.config.cluster(&name).is_none()
            || Confirm::new(&format!("Cluster {name:?} exists. Replace it?"))
                .with_default(false)
                .prompt()?
        {
            return Ok(name);
        }
    }
}

fn brokers(prompt: &str, default: Option<&str>) -> anyhow::Result<Vec<String>> {
    let mut t = Text::new(prompt)
        .with_help_message("HOST:PORT, comma-separated")
        .with_validator(|s: &str| {
            let bad = s
                .split(',')
                .map(str::trim)
                .find(|b| b.is_empty() || !b.contains(':'));
            Ok(match bad {
                Some(b) => Validation::Invalid(format!("{b:?} is not HOST:PORT").into()),
                None => Validation::Valid,
            })
        });
    if let Some(d) = default {
        t = t.with_default(d);
    }
    Ok(t.prompt()?
        .split(',')
        .map(|b| b.trim().to_string())
        .collect())
}

fn required(prompt: &str) -> anyhow::Result<String> {
    Ok(Text::new(prompt)
        .with_validator(|s: &str| {
            Ok(if s.trim().is_empty() {
                Validation::Invalid("required".into())
            } else {
                Validation::Valid
            })
        })
        .prompt()?
        .trim()
        .to_string())
}

fn optional(prompt: &str) -> anyhow::Result<Option<String>> {
    let v = Text::new(prompt).prompt()?;
    Ok(Some(v.trim().to_string()).filter(|v| !v.is_empty()))
}

fn secret(prompt: &str) -> anyhow::Result<String> {
    Ok(Password::new(prompt)
        .with_display_mode(PasswordDisplayMode::Masked)
        .with_display_toggle_enabled()
        .without_confirmation()
        .with_help_message("or a reference: env:NAME, cmd:COMMAND; Ctrl+R shows the input")
        .with_validator(|s: &str| {
            Ok(if s.is_empty() {
                Validation::Invalid("required".into())
            } else {
                Validation::Valid
            })
        })
        .prompt()?)
}

fn confluent(name: &str, warnings: &mut Vec<String>) -> anyhow::Result<Cluster> {
    const KEY: &str = "Enter bootstrap server and API key";
    const FILE: &str = "Read a client.properties file";
    const PASTE: &str = "Paste client.properties (opens your editor)";
    let how = Select::new("How do you want to connect?", vec![KEY, FILE, PASTE])
        .with_help_message(
            "client.properties: Cloud console → your cluster → Clients → pick a language",
        )
        .prompt()?;
    let text = match how {
        KEY => {
            let bootstrap = brokers("Bootstrap server", None)?;
            let api_key = required("API key")?;
            let api_secret = secret("API secret")?;
            let sr_url = optional("Schema Registry URL (optional)")?;
            let (sr_api_key, sr_api_secret) = if sr_url.is_some() {
                (
                    Some(required("Schema Registry API key")?),
                    Some(secret("Schema Registry API secret")?),
                )
            } else {
                (None, None)
            };
            return Ok(onboarding::confluent(
                name,
                ConfluentInput {
                    bootstrap,
                    api_key,
                    api_secret,
                    sr_url,
                    sr_api_key,
                    sr_api_secret,
                },
            )?);
        }
        FILE => {
            let path = required("Path to client.properties")?;
            add::read_file(std::path::Path::new(&shellexpand_home(&path)))?
        }
        _ => inquire::Editor::new("client.properties")
            .with_file_extension(".properties")
            .with_predefined_text(
                "# Paste the client.properties snippet from the Confluent Cloud console here.\n",
            )
            .prompt()?,
    };
    let Imported {
        mut cluster,
        warnings: w,
    } = onboarding::from_properties(name, &onboarding::parse_properties(&text))?;
    warnings.extend(w);
    cluster.provider = Some(Provider::Confluent.as_str().into());
    fill_placeholders(&mut cluster)?;
    Ok(cluster)
}

/// The console snippet contains {{ CLUSTER_API_KEY }} etc. unless the user
/// created a key while downloading it; ask for those values.
fn fill_placeholders(c: &mut Cluster) -> anyhow::Result<()> {
    let is_placeholder = |v: &str| v.contains("{{") || v.is_empty();
    if let Some(s) = &mut c.sasl {
        if is_placeholder(&s.username) {
            s.username = required("API key")?;
        }
        if is_placeholder(&s.password) {
            s.password = secret("API secret")?;
        }
    }
    if let Some(sr) = &mut c.schema_registry_credentials {
        if is_placeholder(&sr.username) {
            sr.username = required("Schema Registry API key")?;
        }
        if is_placeholder(&sr.password) {
            sr.password = secret("Schema Registry API secret")?;
        }
    }
    Ok(())
}

fn shellexpand_home(p: &str) -> String {
    match (p.strip_prefix("~/"), dirs::home_dir()) {
        (Some(rest), Some(home)) => home.join(rest).display().to_string(),
        _ => p.to_string(),
    }
}

fn msk(name: &str, warnings: &mut Vec<String>) -> anyhow::Result<Cluster> {
    const IAM: &str = "IAM (AWS credentials)";
    const SCRAM: &str = "SASL/SCRAM (Secrets Manager)";
    const TLS: &str = "Mutual TLS (client certificate)";
    let auth = Select::new("Authentication", vec![IAM, SCRAM, TLS]).prompt()?;
    let port = match auth {
        IAM => "9098",
        SCRAM => "9096",
        _ => "9094",
    };
    let bootstrap = brokers(&format!("Bootstrap brokers (port {port})"), None)?;
    let (auth, profile, region) = match auth {
        IAM => {
            let profile = Text::new("AWS profile (optional)")
                .with_default(&std::env::var("AWS_PROFILE").unwrap_or_default())
                .with_help_message("empty: default credential chain (env, SSO, instance role)")
                .prompt()?;
            let derived = bootstrap
                .iter()
                .find_map(|b| kaf_core::profile::msk_region(b));
            let region = match derived {
                Some(_) => None,
                None => optional("AWS region (optional; e.g. eu-west-1)")?,
            };
            (
                MskAuth::Iam,
                Some(profile).filter(|p| !p.is_empty()),
                region,
            )
        }
        SCRAM => (
            MskAuth::Scram {
                user: required("SCRAM user")?,
                password: secret("SCRAM password")?,
            },
            None,
            None,
        ),
        _ => (
            MskAuth::Tls {
                ca_file: optional("CA certificate (PEM, optional; default: OS trust store)")?,
                cert_file: required("Client certificate (PEM)")?,
                key_file: required("Client private key (PEM)")?,
            },
            None,
            None,
        ),
    };
    warnings.extend(onboarding::msk_port_hint(&auth, &bootstrap));
    Ok(onboarding::msk(
        name,
        MskInput {
            bootstrap,
            auth,
            profile,
            region,
        },
    )?)
}

trait OauthPrompt {
    fn required(&self, prompt: &str) -> anyhow::Result<String>;
    fn secret(&self, prompt: &str) -> anyhow::Result<String>;
    fn optional(&self, prompt: &str) -> anyhow::Result<Option<String>>;
}

struct TerminalPrompt;

impl OauthPrompt for TerminalPrompt {
    fn required(&self, prompt: &str) -> anyhow::Result<String> {
        required(prompt)
    }

    fn secret(&self, prompt: &str) -> anyhow::Result<String> {
        secret(prompt)
    }

    fn optional(&self, prompt: &str) -> anyhow::Result<Option<String>> {
        optional(prompt)
    }
}

fn oauthbearer_sasl(p: &impl OauthPrompt) -> anyhow::Result<Sasl> {
    Ok(Sasl {
        mechanism: "OAUTHBEARER".into(),
        token_url: p.required("Token endpoint URL (https://...)")?,
        client_id: p.required("Client ID")?,
        client_secret: p.secret("Client secret")?,
        audience: p
            .optional("Audience (optional, required by some providers)")?
            .unwrap_or_default(),
        scopes: p
            .optional("Scopes (optional, space-separated)")?
            .map(|s| s.split_whitespace().map(String::from).collect())
            .unwrap_or_default(),
        ..Default::default()
    })
}

fn generic_sasl(
    mechanism: &str,
    p: &impl OauthPrompt,
) -> anyhow::Result<(Option<Sasl>, Option<String>)> {
    const NONE: &str = "None";
    let sasl = match mechanism {
        NONE => None,
        "OAUTHBEARER" => Some(oauthbearer_sasl(p)?),
        "AWS_MSK_IAM" => Some(Sasl {
            mechanism: mechanism.into(),
            ..Default::default()
        }),
        _ => Some(Sasl {
            mechanism: mechanism.into(),
            username: p.required("Username")?,
            password: p.secret("Password")?,
            ..Default::default()
        }),
    };
    let aws_profile = if mechanism == "AWS_MSK_IAM" {
        p.optional("AWS profile (optional)")?
    } else {
        None
    };
    Ok((sasl, aws_profile))
}

fn generic(name: &str) -> anyhow::Result<Cluster> {
    let brokers = brokers("Bootstrap servers", None)?;
    let tls = Confirm::new("Use TLS?").with_default(true).prompt()?;
    const NONE: &str = "None";
    let mechanism = Select::new(
        "SASL mechanism",
        vec![
            NONE,
            "PLAIN",
            "SCRAM-SHA-256",
            "SCRAM-SHA-512",
            "OAUTHBEARER",
            "AWS_MSK_IAM",
        ],
    )
    .prompt()?;
    let mut c = Cluster {
        name: name.into(),
        provider: Some(Provider::Generic.as_str().into()),
        brokers,
        ..Default::default()
    };
    let (sasl, aws_profile) = generic_sasl(mechanism, &TerminalPrompt)?;
    c.sasl = sasl;
    if let Some(profile) = aws_profile {
        c.aws = Some(Aws {
            profile: Some(profile),
            ..Default::default()
        });
    }
    if tls {
        let cafile = optional("CA certificate (PEM, optional; default: OS trust store)")?
            .unwrap_or_default();
        let clientfile =
            optional("Client certificate for mutual TLS (PEM, optional)")?.unwrap_or_default();
        let clientkeyfile = if clientfile.is_empty() {
            String::new()
        } else {
            required("Client private key (PEM)")?
        };
        c.tls = Some(Tls {
            cafile,
            clientfile,
            clientkeyfile,
            ..Default::default()
        });
    }
    c.security_protocol = match (c.sasl.is_some(), tls) {
        (true, true) => "SASL_SSL",
        (true, false) => "SASL_PLAINTEXT",
        (false, true) => "SSL",
        (false, false) => "PLAINTEXT",
    }
    .into();
    if let Some(url) = optional("Schema Registry URL (optional)")? {
        c.schema_registry_url = url;
        if Confirm::new("Does Schema Registry need a username and password?")
            .with_default(false)
            .prompt()?
        {
            c.schema_registry_credentials = Some(Credentials {
                username: required("Schema Registry username")?,
                password: secret("Schema Registry password")?,
            });
        }
    }
    Ok(c)
}

/// "Kubernetes": pick a context, a discovered cluster, a listener and
/// credentials; the entry tunnels through the Kubernetes API and references
/// secrets in the cluster (RFC 0007).
async fn kubernetes(ctx: &Ctx) -> anyhow::Result<(Cluster, Vec<String>)> {
    use kaf_core::k8s::Credentials as K8sCreds;
    use kaf_core::provider::k8s::discover_in;
    use kaf_k8s::{Auth, DiscoveredCluster, KubeContext, Listener, Scope};

    struct Choice<T>(String, T);
    impl<T> std::fmt::Display for Choice<T> {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }

    let kube_contexts = kaf_k8s::contexts()?;
    if kube_contexts.names.is_empty() {
        bail!("the kubeconfig has no contexts; configure kubectl first");
    }
    let context = match (&ctx.kube_context, kube_contexts.names.as_slice()) {
        (Some(c), _) => c.clone(),
        (None, [only]) => only.clone(),
        (None, names) => {
            let cursor = kube_contexts
                .current
                .as_ref()
                .and_then(|c| names.iter().position(|n| n == c))
                .unwrap_or(0);
            Select::new("Kubernetes context", names.to_vec())
                .with_starting_cursor(cursor)
                .prompt()?
        }
    };
    let kube = KubeContext::connect(Some(&context), ctx.kube_namespace.as_deref()).await?;
    eprintln!("Looking for Kafka clusters in {}...", kube.describe());
    let mut found = discover_in(&kube, &[Scope::All]).await?;
    if found.clusters.is_empty() {
        // Namespace-scoped users can't list everything.
        let ns = discover_in(&kube, &[Scope::Namespace(kube.namespace().to_string())]).await?;
        if !ns.clusters.is_empty() {
            found = ns;
        }
    }
    for w in &found.warnings {
        eprintln!("warning: {w}");
    }
    if found.clusters.is_empty() {
        bail!(
            "no Kafka clusters found in {}; Strimzi, Redpanda Operator, Confluent for Kubernetes and Services with Kafka ports are detected (see `kaf k8s ls -A`)",
            kube.describe()
        );
    }

    let choices: Vec<Choice<&DiscoveredCluster>> = found
        .clusters
        .iter()
        .map(|c| {
            Choice(
                format!(
                    "{}/{}  ({}, {} listener{})",
                    c.namespace,
                    c.name,
                    c.source.as_str(),
                    c.listeners.len(),
                    if c.listeners.len() == 1 { "" } else { "s" }
                ),
                c,
            )
        })
        .collect();
    let cluster = match choices.as_slice() {
        [only] => only.1,
        _ => Select::new("Kafka cluster", choices).prompt()?.1,
    };

    let preferred = cluster.preferred_listener().map(|l| l.name.clone());
    let listener_choices: Vec<Choice<&Listener>> = cluster
        .listeners
        .iter()
        .map(|l| {
            Choice(
                format!(
                    "{}  {}  [{}{}{}]",
                    l.name,
                    l.bootstrap,
                    if l.tls { "TLS, " } else { "" },
                    if l.auth == Auth::Tls {
                        "mutual TLS".to_string()
                    } else {
                        l.auth.to_string()
                    },
                    if l.external { ", external" } else { "" }
                ),
                l,
            )
        })
        .collect();
    if listener_choices.is_empty() {
        bail!("{} has no listeners", cluster.config_name());
    }
    let cursor = listener_choices
        .iter()
        .position(|c| Some(&c.1.name) == preferred.as_ref())
        .unwrap_or(0);
    let listener = match listener_choices.as_slice() {
        [only] => only.1,
        _ => {
            Select::new("Listener (internal ones use the tunnel)", listener_choices)
                .with_starting_cursor(cursor)
                .prompt()?
                .1
        }
    };

    // Credentials: a discovered user, or typed ones.
    let creds = {
        let mechanism = listener.auth.sasl_mechanism();
        let users: Vec<_> = cluster
            .users
            .iter()
            .filter(|u| match listener.auth {
                Auth::Tls => u.certificate.is_some(),
                _ => u.password.is_some() && u.auth.sasl_mechanism() == mechanism,
            })
            .collect();
        let needs = !matches!(listener.auth, Auth::None);
        match (users.as_slice(), needs) {
            (_, false) => K8sCreds::Auto,
            ([only], _) => K8sCreds::User(only.name.clone()),
            ([], _) if listener.auth == Auth::Tls => K8sCreds::Auto,
            ([], _) => {
                let known = listener.auth != Auth::Unknown;
                if Confirm::new("Does this listener need a username and password?")
                    .with_default(known)
                    .prompt()?
                {
                    K8sCreds::Password {
                        username: required("SASL username")?,
                        password: secret("SASL password")?,
                    }
                } else {
                    K8sCreds::Auto
                }
            }
            (many, _) => {
                let names: Vec<String> = many.iter().map(|u| u.name.clone()).collect();
                K8sCreds::User(Select::new("Kafka user", names).prompt()?)
            }
        }
    };

    let name = ask_name(ctx, &cluster.config_name())?;
    let entry =
        crate::cmd::k8s::linked_entry(ctx, cluster, listener, &context, Some(&name), &creds)?;
    crate::cmd::k8s::check_rbac(&kube, cluster, &entry.cluster).await?;
    Ok((entry.cluster, entry.notes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Default)]
    struct FakePrompt {
        asked: std::cell::RefCell<Vec<String>>,
    }

    impl OauthPrompt for FakePrompt {
        fn required(&self, prompt: &str) -> anyhow::Result<String> {
            Ok(match prompt {
                "Token endpoint URL (https://...)" => "https://idp/token",
                "Client ID" => "cid",
                other => panic!("unexpected required prompt {other:?}"),
            }
            .into())
        }

        fn secret(&self, prompt: &str) -> anyhow::Result<String> {
            assert_eq!(prompt, "Client secret");
            Ok("secret".into())
        }

        fn optional(&self, prompt: &str) -> anyhow::Result<Option<String>> {
            self.asked.borrow_mut().push(prompt.to_string());
            Ok(match prompt {
                "Audience (optional, required by some providers)" => {
                    Some("cloudv2-production.redpanda.cloud".into())
                }
                "Scopes (optional, space-separated)" => Some("kafka:read kafka:write".into()),
                "AWS profile (optional)" => Some("data-prod".into()),
                other => panic!("unexpected optional prompt {other:?}"),
            })
        }
    }

    #[test]
    fn generic_oauthbearer_asks_for_the_audience_and_stores_it() {
        let prompt = FakePrompt::default();
        let (sasl, aws_profile) = generic_sasl("OAUTHBEARER", &prompt).unwrap();
        assert!(aws_profile.is_none());
        assert_eq!(
            *prompt.asked.borrow(),
            [
                "Audience (optional, required by some providers)",
                "Scopes (optional, space-separated)"
            ]
            .map(String::from)
        );
        let s = sasl.unwrap();
        assert_eq!(s.mechanism, "OAUTHBEARER");
        assert_eq!(s.audience, "cloudv2-production.redpanda.cloud");
        assert_eq!(s.scopes, vec!["kafka:read", "kafka:write"]);
    }

    #[test]
    fn generic_oauthbearer_without_an_audience_leaves_it_empty() {
        struct NoAudience;
        impl OauthPrompt for NoAudience {
            fn required(&self, prompt: &str) -> anyhow::Result<String> {
                match prompt {
                    "Token endpoint URL (https://...)" => Ok("https://idp/token".into()),
                    "Client ID" => Ok("cid".into()),
                    other => panic!("unexpected required prompt {other:?}"),
                }
            }
            fn secret(&self, _: &str) -> anyhow::Result<String> {
                Ok("secret".into())
            }
            fn optional(&self, _: &str) -> anyhow::Result<Option<String>> {
                Ok(None)
            }
        }
        let (sasl, _) = generic_sasl("OAUTHBEARER", &NoAudience).unwrap();
        let s = sasl.unwrap();
        assert!(s.audience.is_empty());
        assert!(s.scopes.is_empty());
    }

    #[test]
    fn generic_other_mechanisms_keep_their_prompts() {
        let (sasl, aws_profile) = generic_sasl("AWS_MSK_IAM", &FakePrompt::default()).unwrap();
        assert_eq!(sasl.unwrap().mechanism, "AWS_MSK_IAM");
        assert_eq!(aws_profile.as_deref(), Some("data-prod"));

        struct Plain;
        impl OauthPrompt for Plain {
            fn required(&self, prompt: &str) -> anyhow::Result<String> {
                match prompt {
                    "Username" => Ok("u".into()),
                    other => panic!("unexpected required prompt {other:?}"),
                }
            }
            fn secret(&self, _: &str) -> anyhow::Result<String> {
                Ok("p".into())
            }
            fn optional(&self, _: &str) -> anyhow::Result<Option<String>> {
                Ok(None)
            }
        }
        let (sasl, _) = generic_sasl("PLAIN", &Plain).unwrap();
        let s = sasl.unwrap();
        assert_eq!((s.username.as_str(), s.password.as_str()), ("u", "p"));
        assert!(generic_sasl("None", &Plain).unwrap().0.is_none());
    }
}
