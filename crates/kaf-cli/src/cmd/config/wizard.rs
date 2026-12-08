//! `kaf config add` without arguments: the interactive onboarding wizard.

use std::io::IsTerminal;

use anyhow::bail;
use inquire::validator::Validation;
use inquire::{Confirm, InquireError, Password, PasswordDisplayMode, Select, Text};
use kaf_core::config::{Aws, Cluster, Credentials, Sasl, Tls};
use kaf_core::onboarding::{
    self, ConfluentInput, Imported, MskAuth, MskInput, Provider, RedpandaInput,
};

use super::add::{self, AddCommon};
use crate::Ctx;

const LOCAL: &str = "Local / self-hosted (no auth)";
const CONFLUENT: &str = "Confluent Cloud";
const REDPANDA: &str = "Redpanda Cloud";
const MSK: &str = "Amazon MSK";
const EVENTHUBS: &str = "Azure Event Hubs";
const GENERIC: &str = "Other (SASL, TLS, OAuth, mTLS)";

pub async fn run(ctx: &mut Ctx, common: &AddCommon) -> anyhow::Result<()> {
    if !std::io::stdin().is_terminal() || !std::io::stderr().is_terminal() {
        bail!(
            "`kaf config add` asks questions and needs a terminal; in scripts use \
             `kaf config add confluent|redpanda|msk|eventhubs|generic NAME ...` (see --help)"
        );
    }
    match ask(ctx) {
        Ok((cluster, warnings)) => {
            // The user confirmed overwriting in the name prompt.
            let common = AddCommon {
                force: true,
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

fn ask(ctx: &Ctx) -> anyhow::Result<(Cluster, Vec<String>)> {
    let kind = Select::new(
        "Where is your cluster?",
        vec![LOCAL, CONFLUENT, REDPANDA, MSK, EVENTHUBS, GENERIC],
    )
    .prompt()?;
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
    c.sasl = match mechanism {
        NONE => None,
        "OAUTHBEARER" => Some(Sasl {
            mechanism: mechanism.into(),
            token_url: required("Token endpoint URL (https://...)")?,
            client_id: required("Client ID")?,
            client_secret: secret("Client secret")?,
            scopes: optional("Scopes (optional, space-separated)")?
                .map(|s| s.split_whitespace().map(String::from).collect())
                .unwrap_or_default(),
            ..Default::default()
        }),
        "AWS_MSK_IAM" => {
            if let Some(profile) = optional("AWS profile (optional)")? {
                c.aws = Some(Aws {
                    profile: Some(profile),
                    ..Default::default()
                });
            }
            Some(Sasl {
                mechanism: mechanism.into(),
                ..Default::default()
            })
        }
        _ => Some(Sasl {
            mechanism: mechanism.into(),
            username: required("Username")?,
            password: secret("Password")?,
            ..Default::default()
        }),
    };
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
