//! Forms for cluster and provider management (RFC 0011 "TUI and desktop").

use kaf_core::provider::Missing;
use serde_yaml_ng::{Mapping, Value};

use super::{Field, Form, FormKind, Submit};
use kaf_core::provider::EntryCredentials;

use crate::manage::{ClusterEdit, ClusterSpec, DiscKey, Op};
use crate::model::ClusterRow;

const K8S_SETTINGS: [&str; 3] = ["context", "namespaces", "kinds"];

/// `a, b c` → `[a, b, c]`.
fn list(s: &str) -> Vec<String> {
    s.split(|c: char| c == ',' || c.is_whitespace())
        .filter(|p| !p.is_empty())
        .map(str::to_string)
        .collect()
}

fn opt(s: String) -> Option<String> {
    let t = s.trim();
    (!t.is_empty()).then(|| t.to_string())
}

fn seq(items: Vec<String>) -> Value {
    Value::Sequence(items.into_iter().map(Value::String).collect())
}

/// The k8s settings fields, prefilled from `settings`.
fn k8s_fields(settings: &Mapping) -> Vec<Field> {
    vec![
        Field::text(
            "Context",
            "kube context; empty = the current one",
            &joined(settings.get("context")),
        ),
        Field::text(
            "Namespaces",
            "kafka, redpanda; empty = all namespaces",
            &joined(settings.get("namespaces")),
        ),
        Field::text(
            "Kinds",
            "strimzi, redpanda, confluent, service; empty = all",
            &joined(settings.get("kinds")),
        ),
    ]
}

/// `base` with the k8s settings of `k8s_fields` at `first` (context,
/// namespaces, kinds); other keys stay.
fn k8s_settings(f: &Form, first: usize, base: &Mapping) -> Mapping {
    let mut next = base.clone();
    for key in K8S_SETTINGS {
        next.remove(key);
    }
    if let Some(c) = opt(f.text_of(first)) {
        next.insert("context".into(), c.into());
    }
    for (i, key) in [(first + 1, "namespaces"), (first + 2, "kinds")] {
        let items = list(&f.text_of(i));
        if !items.is_empty() {
            next.insert(key.into(), seq(items));
        }
    }
    next
}

fn joined(v: Option<&Value>) -> String {
    match v {
        Some(Value::Sequence(s)) => s
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(", "),
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    }
}

impl Form {
    /// Asks only for what the import lacks.
    pub fn import_credentials(provider: &str, key: DiscKey, path: &str, missing: Missing) -> Self {
        let (fields, note) = match &missing {
            Missing::Password { mechanism } => (
                vec![
                    Field::text("Username", "SASL user", ""),
                    Field::secret(
                        "Password",
                        "password, or env:VAR, keyring:…, k8s-secret:NS/NAME#KEY",
                    ),
                ],
                format!(
                    "{path} needs {mechanism} credentials and kaf found no user it can read. A typed password goes to the OS keychain if there is one, else into the config file (readable only by you)."
                ),
            ),
            Missing::User { users } => (
                vec![Field::text(
                    "User",
                    "the user resource to connect as",
                    users.first().map_or("", String::as_str),
                )],
                format!("{path} has several users: {}. Pick one.", users.join(", ")),
            ),
        };
        let mut f = Self::new(
            FormKind::ImportCredentials {
                provider: provider.to_string(),
                key,
                missing,
            },
            format!("Import {path}"),
            "Import",
            fields,
        );
        f.note = Some(note);
        f
    }

    pub fn add_cluster() -> Self {
        let mut f = Self::new(
            FormKind::AddCluster,
            "Add cluster",
            "Add",
            vec![
                Field::text("Name", "e.g. staging", ""),
                Field::text("Brokers", "host:9092, host2:9092", ""),
                Field::text(
                    "Security",
                    "PLAINTEXT · SSL · SASL_PLAINTEXT · SASL_SSL; empty = from the rest",
                    "",
                ),
                Field::text(
                    "Mechanism",
                    "PLAIN · SCRAM-SHA-256 · SCRAM-SHA-512; empty = none",
                    "",
                ),
                Field::text("Username", "SASL user", ""),
                Field::secret("Password", "password, or env:VAR, keyring:…, cmd:…"),
                Field::text("Registry", "Schema Registry URL; empty = look for one", ""),
                Field::check("Read-only", false),
            ],
        );
        f.note = Some(
            "Like `kaf clusters add NAME -b HOST:PORT`. A typed password goes to the OS keychain if there is one, else into the config file. The connection is checked after saving.".into(),
        );
        f
    }

    pub fn edit_cluster(c: &ClusterRow) -> Self {
        let sasl = c.username.is_some();
        let mut fields = vec![
            Field::text("Name", "entry name", &c.name),
            Field::text("Brokers", "host:9092, host2:9092", &c.brokers.join(", ")),
            Field::text(
                "Registry",
                "Schema Registry URL; empty = none",
                c.schema_registry.as_deref().unwrap_or(""),
            ),
            Field::text(
                "Color",
                "red, orange, green, blue, purple; empty = none",
                c.color.as_deref().unwrap_or(""),
            ),
            Field::check("Read-only", c.read_only),
        ];
        if sasl {
            fields.push(Field::text(
                "Username",
                "SASL user",
                c.username.as_deref().unwrap_or(""),
            ));
            fields.push(Field::secret("Password", "empty keeps the current one"));
        }
        let orig = fields.iter().map(Field::value).collect();
        let mut f = Self::new(
            FormKind::EditCluster {
                name: c.name.clone(),
                orig,
                sasl,
            },
            format!("Edit {}", c.name),
            "Save",
            fields,
        );
        f.note = Some(match &c.source {
            Some(s) => format!(
                "Only changed fields are saved. Brokers and auth come from {} again on sync (S).",
                s.provider
            ),
            None => "Only changed fields are saved; the rest of the entry stays as it is.".into(),
        });
        f
    }

    pub fn rename_cluster(name: &str) -> Self {
        let mut f = Self::new(
            FormKind::RenameCluster {
                name: name.to_string(),
            },
            format!("Rename {name}"),
            "Rename",
            vec![Field::text("New name", "entry name", name)],
        );
        f.note = Some(
            "`-c` and `current-cluster` use the new name; keychain secrets move along.".into(),
        );
        f
    }

    pub fn remove_cluster(name: &str, imported_from: Option<&str>) -> Self {
        let mut f = Self::new(
            FormKind::RemoveCluster {
                name: name.to_string(),
            },
            format!("Remove {name}"),
            "Remove cluster",
            vec![Field::text("Confirm", "type the cluster name", "")],
        );
        let again = imported_from
            .map(|p| format!(" You can import it from {p} again."))
            .unwrap_or_default();
        f.note = Some(format!(
            "Removes {name} from the config, and secrets kaf stored for it from the OS keychain. The cluster itself is not touched.{again}"
        ));
        f.danger = true;
        f
    }

    pub fn add_k8s_provider() -> Self {
        let mut f = Self::new(
            FormKind::AddProvider,
            "Add Kubernetes provider",
            "Add",
            std::iter::once(Field::text("Name", "empty = the context name", ""))
                .chain(k8s_fields(&Mapping::new()))
                .collect(),
        );
        f.note = Some(
            "Like `kaf provider add k8s`. The login is the kubeconfig's; kaf discovers the clusters right after.".into(),
        );
        f
    }

    pub fn edit_provider(name: &str, type_id: &str, settings: &Mapping) -> Self {
        let fields = if type_id == kaf_core::provider::k8s::TYPE_ID {
            std::iter::once(Field::text("Name", "provider name", name))
                .chain(k8s_fields(settings))
                .collect()
        } else {
            let editable = crate::manage::editable(settings);
            let yaml = if editable.is_empty() {
                String::new()
            } else {
                serde_yaml_ng::to_string(&editable).unwrap_or_default()
            };
            vec![
                Field::text("Name", "provider name", name),
                Field::area("Settings", "YAML, as under providers:", yaml.trim_end(), 6),
            ]
        };
        let mut f = Self::new(
            FormKind::EditProvider {
                name: name.to_string(),
                type_id: type_id.to_string(),
                settings: settings.clone(),
            },
            format!("Edit provider {name}"),
            "Save",
            fields,
        );
        f.note = Some(
            "A new name is written to the source: of its clusters. Secret settings stay as they are.".into(),
        );
        f
    }

    pub fn remove_provider(name: &str, clusters: usize) -> Self {
        let mut fields = vec![Field::text("Confirm", "type the provider name", "")];
        if clusters > 0 {
            fields.push(Field::check("Remove all", false));
        }
        let mut f = Self::new(
            FormKind::RemoveProvider {
                name: name.to_string(),
            },
            format!("Remove provider {name}"),
            "Remove provider",
            fields,
        );
        f.note = Some(match clusters {
            0 => format!("Removes provider {name} from the config."),
            n => format!(
                "Removes provider {name}. Its {n} cluster{} stay{} in the config, without source: (no sync), unless you tick Remove all.",
                if n == 1 { "" } else { "s" },
                if n == 1 { "s" } else { "" }
            ),
        });
        f.danger = true;
        f
    }

    pub(super) fn validate_manage(&self) -> Result<Submit, String> {
        let text = |i: usize| self.text_of(i);
        let op = match &self.kind {
            FormKind::ImportCredentials {
                provider,
                key,
                missing,
            } => {
                let creds = match missing {
                    Missing::Password { .. } => {
                        let username = text(0).trim().to_string();
                        let password = text(1);
                        if username.is_empty() {
                            return Err("Enter the username.".into());
                        }
                        if password.is_empty() {
                            return Err(
                                "Enter the password, or a reference like env:KAFKA_PASSWORD."
                                    .into(),
                            );
                        }
                        EntryCredentials::Password { username, password }
                    }
                    Missing::User { users } => {
                        let user = text(0).trim().to_string();
                        if !users.contains(&user) {
                            return Err(format!("Pick one of: {}.", users.join(", ")));
                        }
                        EntryCredentials::User(user)
                    }
                };
                Op::Import {
                    provider: provider.clone(),
                    clusters: vec![key.clone()],
                    creds,
                }
            }
            FormKind::AddCluster => {
                let name = text(0).trim().to_string();
                if name.is_empty() {
                    return Err("Enter a name for the cluster.".into());
                }
                let brokers = list(&text(1));
                if brokers.is_empty() {
                    return Err("Enter at least one broker, e.g. localhost:9092.".into());
                }
                if let Some(b) = brokers.iter().find(|b| !b.contains(':')) {
                    return Err(format!("Brokers are HOST:PORT, got {b:?}."));
                }
                let username = opt(text(4));
                let password = Some(text(5)).filter(|p| !p.is_empty());
                if password.is_some() && username.is_none() {
                    return Err("A password needs a username.".into());
                }
                Op::AddCluster(ClusterSpec {
                    name,
                    brokers,
                    security_protocol: opt(text(2)).map(|s| s.to_ascii_uppercase()),
                    mechanism: opt(text(3)).map(|s| s.to_ascii_uppercase()),
                    username,
                    password,
                    schema_registry: opt(text(6)),
                    read_only: self.fields[7].checked(),
                })
            }
            FormKind::EditCluster { name, orig, sasl } => {
                let changed = |i: usize| (self.fields[i].value() != orig[i]).then(|| text(i));
                let new_name = changed(0).map(|n| n.trim().to_string());
                if new_name.as_deref() == Some("") {
                    return Err("The name can't be empty.".into());
                }
                let brokers = changed(1).map(|b| list(&b));
                if brokers.as_ref().is_some_and(Vec::is_empty) {
                    return Err("Enter at least one broker.".into());
                }
                let edit = ClusterEdit {
                    name: new_name,
                    brokers,
                    schema_registry_url: changed(2).map(|u| u.trim().to_string()),
                    color: changed(3).map(opt),
                    read_only: (self.fields[4].value() != orig[4])
                        .then(|| self.fields[4].checked()),
                    username: if *sasl {
                        changed(5).map(|u| u.trim().to_string())
                    } else {
                        None
                    },
                    password: if *sasl {
                        Some(text(6)).filter(|p| !p.is_empty())
                    } else {
                        None
                    },
                };
                if edit == ClusterEdit::default() {
                    return Err("Nothing changed.".into());
                }
                Op::EditCluster {
                    name: name.clone(),
                    edit,
                }
            }
            FormKind::RenameCluster { name } => {
                let new = text(0).trim().to_string();
                if new.is_empty() || new == *name {
                    return Err("Enter a new name.".into());
                }
                Op::EditCluster {
                    name: name.clone(),
                    edit: ClusterEdit {
                        name: Some(new),
                        ..Default::default()
                    },
                }
            }
            FormKind::RemoveCluster { name } => {
                if text(0).trim() != name {
                    return Err(format!("Type {name} exactly to confirm."));
                }
                Op::RemoveCluster { name: name.clone() }
            }
            FormKind::AddProvider => Op::AddProvider {
                type_id: kaf_core::provider::k8s::TYPE_ID.into(),
                name: opt(text(0)),
                settings: k8s_settings(self, 1, &Mapping::new()),
            },
            FormKind::EditProvider {
                name,
                type_id,
                settings,
            } => {
                let new_name = text(0).trim().to_string();
                if new_name.is_empty() {
                    return Err("The name can't be empty.".into());
                }
                let next = if type_id == kaf_core::provider::k8s::TYPE_ID {
                    k8s_settings(self, 1, settings)
                } else {
                    let yaml = text(1);
                    let edited: Mapping = if yaml.trim().is_empty() {
                        Mapping::new()
                    } else {
                        serde_yaml_ng::from_str(&yaml)
                            .map_err(|e| format!("Settings are not a YAML mapping: {e}"))?
                    };
                    crate::manage::merged(settings, edited)
                };
                Op::EditProvider {
                    name: name.clone(),
                    new_name,
                    settings: next,
                }
            }
            FormKind::RemoveProvider { name } => {
                if text(0).trim() != name {
                    return Err(format!("Type {name} exactly to confirm."));
                }
                Op::RemoveProvider {
                    name: name.clone(),
                    with_clusters: self.fields.get(1).is_some_and(Field::checked),
                }
            }
            _ => return Err("not a management form".into()),
        };
        Ok(Submit::Manage(op))
    }
}
