//! What the management forms of the front ends type, checked and turned into
//! manager [`Op`](super::Op) parts. Messages are for showing next to the form.

use serde_yaml_ng::{Mapping, Value};

use super::{ClusterEdit, ClusterSpec, editable, merged};
use crate::config::Cluster;
use crate::provider::{EntryCredentials, Missing};

/// The settings the k8s provider forms edit.
pub const K8S_SETTINGS: [&str; 3] = ["context", "namespaces", "kinds"];

/// `a, b c` → `[a, b, c]`.
pub fn list(s: &str) -> Vec<String> {
    s.split(|c: char| c == ',' || c.is_whitespace())
        .filter(|p| !p.is_empty())
        .map(str::to_string)
        .collect()
}

/// The trimmed text, `None` if empty.
pub fn opt(s: &str) -> Option<String> {
    let t = s.trim();
    (!t.is_empty()).then(|| t.to_string())
}

/// A setting for a text field: lists joined with `, `.
pub fn joined(v: Option<&Value>) -> String {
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

/// `base` with the k8s settings typed (empty: unset); other keys stay.
pub fn k8s_settings(base: &Mapping, context: &str, namespaces: &str, kinds: &str) -> Mapping {
    let mut next = base.clone();
    for key in K8S_SETTINGS {
        next.remove(key);
    }
    if let Some(c) = opt(context) {
        next.insert("context".into(), c.into());
    }
    for (text, key) in [(namespaces, "namespaces"), (kinds, "kinds")] {
        let items = list(text);
        if !items.is_empty() {
            next.insert(
                key.into(),
                Value::Sequence(items.into_iter().map(Value::String).collect()),
            );
        }
    }
    next
}

/// The editable (non-secret) settings as YAML, for a text area.
pub fn settings_yaml(settings: &Mapping) -> String {
    let editable = editable(settings);
    if editable.is_empty() {
        return String::new();
    }
    serde_yaml_ng::to_string(&editable)
        .unwrap_or_default()
        .trim_end()
        .to_string()
}

/// The editable settings on one line (JSON, which is YAML too), for a
/// single-line field.
pub fn settings_line(settings: &Mapping) -> String {
    let editable = editable(settings);
    if editable.is_empty() {
        return String::new();
    }
    serde_json::to_string(&editable).unwrap_or_default()
}

/// A provider's new name.
pub fn provider_name(typed: &str) -> Result<String, String> {
    let name = typed.trim().to_string();
    if name.is_empty() {
        return Err("The name can't be empty.".into());
    }
    Ok(name)
}

/// Settings edited as YAML, plus the secret settings of `original`.
pub fn provider_settings(original: &Mapping, yaml: &str) -> Result<Mapping, String> {
    let edited: Mapping = if yaml.trim().is_empty() {
        Mapping::new()
    } else {
        serde_yaml_ng::from_str(yaml)
            .map_err(|e| format!("Settings are not a YAML mapping: {e}"))?
    };
    Ok(merged(original, edited))
}

/// What an import lacked, answered: `first` is the username or the picked
/// user, `second` the password.
pub fn credentials(
    missing: &Missing,
    first: &str,
    second: &str,
) -> Result<EntryCredentials, String> {
    match missing {
        Missing::Password { .. } => {
            let username = first.trim().to_string();
            if username.is_empty() {
                return Err("Enter the username.".into());
            }
            if second.is_empty() {
                return Err("Enter the password, or a reference like env:KAFKA_PASSWORD.".into());
            }
            Ok(EntryCredentials::Password {
                username,
                password: second.to_string(),
            })
        }
        Missing::User { users } => {
            let user = first.trim().to_string();
            if !users.contains(&user) {
                return Err(format!("Pick one of: {}.", users.join(", ")));
            }
            Ok(EntryCredentials::User(user))
        }
    }
}

/// A cluster typed by hand (`kaf clusters add NAME -b HOST:PORT`).
#[derive(Clone, Copy, Default)]
pub struct NewCluster<'a> {
    pub name: &'a str,
    pub brokers: &'a str,
    pub security: &'a str,
    pub mechanism: &'a str,
    pub username: &'a str,
    pub password: &'a str,
    pub registry: &'a str,
    pub read_only: bool,
}

impl NewCluster<'_> {
    pub fn spec(&self) -> Result<ClusterSpec, String> {
        let name = self.name.trim().to_string();
        if name.is_empty() {
            return Err("Enter a name for the cluster.".into());
        }
        let brokers = list(self.brokers);
        if brokers.is_empty() {
            return Err("Enter at least one broker, e.g. localhost:9092.".into());
        }
        if let Some(b) = brokers.iter().find(|b| !b.contains(':')) {
            return Err(format!("Brokers are HOST:PORT, got {b:?}."));
        }
        let username = opt(self.username);
        let password = Some(self.password.to_string()).filter(|p| !p.is_empty());
        if password.is_some() && username.is_none() {
            return Err("A password needs a username.".into());
        }
        Ok(ClusterSpec {
            name,
            brokers,
            security_protocol: opt(self.security).map(|s| s.to_ascii_uppercase()),
            mechanism: opt(self.mechanism).map(|s| s.to_ascii_uppercase()),
            username,
            password,
            schema_registry: opt(self.registry),
            read_only: self.read_only,
        })
    }
}

/// The fields of an entry an edit form shows; `username` only for SASL
/// entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClusterFields {
    pub name: String,
    /// `host:9092, host2:9092`
    pub brokers: String,
    pub registry: String,
    pub color: String,
    pub read_only: bool,
    pub username: Option<String>,
}

impl ClusterFields {
    pub fn of(c: &Cluster) -> Self {
        Self {
            name: c.name.clone(),
            brokers: c.brokers.join(", "),
            registry: c.schema_registry_url.clone(),
            color: c
                .extra
                .get("color")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string(),
            read_only: c.read_only,
            username: c.sasl.as_ref().map(|s| s.username.clone()),
        }
    }

    /// The changes from `self` to `now` (only changed fields), plus a new
    /// password when one was typed.
    pub fn edit(&self, now: &ClusterFields, password: &str) -> Result<ClusterEdit, String> {
        let changed = |a: &str, b: &str| (a != b).then(|| b.to_string());
        let name = changed(&self.name, &now.name).map(|n| n.trim().to_string());
        if name.as_deref() == Some("") {
            return Err("The name can't be empty.".into());
        }
        let brokers = changed(&self.brokers, &now.brokers).map(|b| list(&b));
        if brokers.as_ref().is_some_and(Vec::is_empty) {
            return Err("Enter at least one broker.".into());
        }
        let sasl = self.username.is_some();
        let edit = ClusterEdit {
            name,
            brokers,
            schema_registry_url: changed(&self.registry, &now.registry)
                .map(|u| u.trim().to_string()),
            color: changed(&self.color, &now.color).map(|c| opt(&c)),
            read_only: (self.read_only != now.read_only).then_some(now.read_only),
            username: match (&self.username, &now.username) {
                (Some(a), Some(b)) => changed(a, b).map(|u| u.trim().to_string()),
                _ => None,
            },
            password: Some(password.to_string()).filter(|p| sasl && !p.is_empty()),
        };
        if edit == ClusterEdit::default() {
            return Err("Nothing changed.".into());
        }
        Ok(edit)
    }
}

/// A new name for entry `name`.
pub fn rename(name: &str, typed: &str) -> Result<String, String> {
    let new = typed.trim().to_string();
    if new.is_empty() || new == name {
        return Err("Enter a new name.".into());
    }
    Ok(new)
}

/// Removing `name` needs it typed exactly.
pub fn confirm(name: &str, typed: &str) -> Result<(), String> {
    if typed.trim() != name {
        return Err(format!("Type {name} exactly to confirm."));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_edit_has_only_the_changed_fields() {
        let c: Cluster = serde_yaml_ng::from_str(
            "{name: a, brokers: ['b:1'], color: red, SASL: {mechanism: PLAIN, username: u, password: p}}",
        )
        .unwrap();
        let before = ClusterFields::of(&c);
        assert_eq!(before.color, "red");
        assert_eq!(before.edit(&before, ""), Err("Nothing changed.".into()));
        let mut now = before.clone();
        now.read_only = true;
        now.color = " ".into();
        let e = before.edit(&now, "new").unwrap();
        assert_eq!(e.read_only, Some(true));
        assert_eq!(e.color, Some(None));
        assert_eq!(e.password.as_deref(), Some("new"));
        assert_eq!((e.name, e.brokers, e.username), (None, None, None));
        now.brokers = ",".into();
        assert!(before.edit(&now, "").is_err());
    }

    #[test]
    fn credentials_ask_for_what_is_missing() {
        let pw = Missing::Password {
            mechanism: "SCRAM-SHA-512".into(),
        };
        assert!(credentials(&pw, " ", "x").is_err());
        assert!(credentials(&pw, "u", "").is_err());
        assert_eq!(
            credentials(&pw, " u ", "env:P"),
            Ok(EntryCredentials::Password {
                username: "u".into(),
                password: "env:P".into()
            })
        );
        let users = Missing::User {
            users: vec!["a".into(), "b".into()],
        };
        assert_eq!(
            credentials(&users, "c", ""),
            Err("Pick one of: a, b.".into())
        );
        assert_eq!(
            credentials(&users, "b", ""),
            Ok(EntryCredentials::User("b".into()))
        );
    }

    #[test]
    fn settings_on_one_line_leave_out_secrets() {
        assert_eq!(settings_line(&Mapping::new()), "");
        let s: Mapping =
            serde_yaml_ng::from_str("{org-id: x, client-secret: 'keyring:kaf/provider/a'}")
                .unwrap();
        let line = settings_line(&s);
        assert_eq!(line, r#"{"org-id":"x"}"#);
        let back: Mapping = serde_yaml_ng::from_str(&line).unwrap();
        assert_eq!(
            provider_settings(&s, &line).unwrap(),
            s,
            "the secret comes back"
        );
        assert_eq!(back.len(), 1);
        assert_eq!(provider_name(" "), Err("The name can't be empty.".into()));
    }

    #[test]
    fn k8s_settings_replace_only_their_keys() {
        let base: Mapping =
            serde_yaml_ng::from_str("{context: old, kinds: [x], other: 1}").unwrap();
        let s = k8s_settings(&base, "", "a, b", "");
        assert_eq!(
            serde_yaml_ng::to_string(&s).unwrap(),
            "other: 1\nnamespaces:\n- a\n- b\n"
        );
    }

    #[test]
    fn new_clusters_need_a_name_and_host_port_brokers() {
        let mut n = NewCluster {
            name: "x",
            brokers: "localhost",
            ..Default::default()
        };
        assert!(n.spec().unwrap_err().contains("HOST:PORT"));
        n.brokers = "localhost:9092";
        n.password = "p";
        assert_eq!(n.spec().unwrap_err(), "A password needs a username.");
        n.username = "u";
        n.mechanism = "plain";
        assert_eq!(n.spec().unwrap().mechanism.as_deref(), Some("PLAIN"));
    }
}
