//! Suggested providers (RFC 0011 "TUI and desktop"): what this machine
//! already knows (kube contexts, rpk Cloud logins per organization, AWS
//! profiles), each offered as one "add" action. Only local files are read:
//! nothing logs in, runs a command or calls an API until the user picks one.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_yaml_ng::{Mapping, Value};

use super::k8s::{K8sSettings, TYPE_ID as K8S};
use super::{Registry, SetupInput};
use crate::config::Config;

pub const REDPANDA_CLOUD: &str = "redpanda-cloud";
pub const MSK: &str = "msk";

/// A provider the user could add with one action.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Suggestion {
    #[serde(rename = "type")]
    pub type_id: String,
    /// Default instance name, free in the config and among the suggestions.
    pub name: String,
    /// What it is: the kube context, the organization name or the AWS profile.
    pub label: String,
    /// Where it was found: `kubeconfig`, `rpk` or `aws`.
    pub origin: &'static str,
    /// The current kube context, rpk's current organization or the default
    /// AWS profile.
    pub current: bool,
    /// Settings for [`super::ProviderType::setup`], as in the config.
    pub settings: Mapping,
}

impl Suggestion {
    pub fn setup(&self) -> SetupInput {
        SetupInput {
            name: Some(self.name.clone()),
            settings: self.settings.clone(),
        }
    }

    /// Whether this build of kaf has the provider type (suggestions for
    /// types that land later are still returned).
    pub fn available(&self, registry: &Registry) -> bool {
        registry.get(&self.type_id).is_some()
    }
}

#[derive(Debug, Default)]
pub struct Suggestions {
    pub items: Vec<Suggestion>,
    /// Files that exist but could not be read or parsed.
    pub warnings: Vec<String>,
}

/// The local files suggestions come from; `None` where a file doesn't exist.
#[derive(Debug, Default)]
pub struct LocalFiles {
    pub kube: Option<Result<kaf_k8s::KubeContexts, String>>,
    /// The text of rpk.yaml.
    pub rpk: Option<Result<String, String>>,
    /// The text of the AWS config file.
    pub aws: Option<Result<String, String>>,
}

impl LocalFiles {
    /// Reads `$KUBECONFIG` or `~/.kube/config`, rpk.yaml, and
    /// `$AWS_CONFIG_FILE` or `~/.aws/config`.
    pub fn read() -> Self {
        let home = dirs::home_dir();
        let kube_exists = std::env::var_os("KUBECONFIG").is_some_and(|v| !v.is_empty())
            || home
                .as_ref()
                .is_some_and(|h| h.join(".kube").join("config").exists());
        let aws = std::env::var_os("AWS_CONFIG_FILE")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .or_else(|| home.map(|h| h.join(".aws").join("config")));
        Self {
            kube: kube_exists.then(|| kaf_k8s::contexts().map_err(|e| e.to_string())),
            rpk: crate::onboarding::rpk_config_path().and_then(|p| text(&p)),
            aws: aws.and_then(|p| text(&p)),
        }
    }
}

fn text(path: &std::path::Path) -> Option<Result<String, String>> {
    match std::fs::read_to_string(path) {
        Ok(t) => Some(Ok(t)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => Some(Err(format!("cannot read {}: {e}", path.display()))),
    }
}

/// Suggestions from the local files, minus what `config` already covers.
pub fn suggest(config: &Config) -> Suggestions {
    suggest_from(config, &LocalFiles::read())
}

pub fn suggest_from(config: &Config, local: &LocalFiles) -> Suggestions {
    let mut out = Suggestions::default();
    let mut found = Vec::new();
    match &local.kube {
        Some(Ok(kube)) => found.extend(kube_contexts(config, kube)),
        Some(Err(e)) => out.warnings.push(e.clone()),
        None => {}
    }
    match &local.rpk {
        Some(Ok(text)) => match rpk_orgs(config, text) {
            Ok(s) => found.extend(s),
            Err(e) => out.warnings.push(format!("cannot parse rpk.yaml: {e}")),
        },
        Some(Err(e)) => out.warnings.push(e.clone()),
        None => {}
    }
    match &local.aws {
        Some(Ok(text)) => found.extend(aws_profiles(config, text)),
        Some(Err(e)) => out.warnings.push(e.clone()),
        None => {}
    }
    for mut s in found {
        s.name = free_name(config, &out.items, &s.name);
        out.items.push(s);
    }
    out
}

fn settings(pairs: &[(&str, Value)]) -> Mapping {
    pairs
        .iter()
        .map(|(k, v)| (Value::from(*k), v.clone()))
        .collect()
}

/// `name`, or `name-2`, `name-3`, ... when a provider or an earlier
/// suggestion has it.
fn free_name(config: &Config, taken: &[Suggestion], name: &str) -> String {
    let free = |n: &str| config.provider(n).is_none() && taken.iter().all(|s| s.name != n);
    if free(name) {
        return name.to_string();
    }
    (2..)
        .map(|i| format!("{name}-{i}"))
        .find(|n| free(n))
        .unwrap_or_default()
}

fn configured<'a>(config: &'a Config, type_id: &'a str) -> impl Iterator<Item = &'a Mapping> {
    config
        .providers
        .iter()
        .filter(move |p| p.type_id == type_id)
        .map(|p| &p.settings)
}

fn setting<'a>(m: &'a Mapping, key: &str) -> Option<&'a str> {
    m.get(key).and_then(Value::as_str)
}

/// Kube contexts no configured k8s provider covers. A provider without
/// `context:` covers the current context.
fn kube_contexts(config: &Config, kube: &kaf_k8s::KubeContexts) -> Vec<Suggestion> {
    let covered: Vec<Option<String>> = config
        .providers
        .iter()
        .filter(|p| p.type_id == K8S)
        .filter_map(|p| K8sSettings::parse(&p.name, &p.settings).ok())
        .map(|s| s.context)
        .collect();
    kube.names
        .iter()
        .filter(|n| {
            let current = kube.current.as_ref() == Some(*n);
            !covered
                .iter()
                .any(|c| c.as_ref() == Some(*n) || (c.is_none() && current))
        })
        .map(|n| Suggestion {
            type_id: K8S.into(),
            name: n.clone(),
            label: n.clone(),
            origin: "kubeconfig",
            current: kube.current.as_ref() == Some(n),
            settings: settings(&[("context", n.as_str().into())]),
        })
        .collect()
}

#[derive(Deserialize)]
struct RpkYaml {
    #[serde(default)]
    current_cloud_auth_org_id: String,
    #[serde(default, alias = "cloud_auths")]
    cloud_auth: Vec<RpkCloudAuth>,
}

/// Only the identity of a login; tokens and client secrets are never read.
#[derive(Deserialize)]
struct RpkCloudAuth {
    #[serde(default)]
    organization: String,
    #[serde(default)]
    org_id: String,
}

/// One suggestion per organization rpk is logged in to, unless a
/// redpanda-cloud provider for that org exists.
fn rpk_orgs(config: &Config, text: &str) -> Result<Vec<Suggestion>, serde_yaml_ng::Error> {
    if text.trim().is_empty() {
        return Ok(Vec::new());
    }
    let rpk: RpkYaml = serde_yaml_ng::from_str(text)?;
    let mut out: Vec<Suggestion> = Vec::new();
    for a in rpk.cloud_auth {
        let id = a.org_id.trim();
        if id.is_empty()
            || configured(config, REDPANDA_CLOUD).any(|m| setting(m, "org-id") == Some(id))
            || out
                .iter()
                .any(|s| setting(&s.settings, "org-id") == Some(id))
        {
            continue;
        }
        let org = a.organization.trim();
        let label = if org.is_empty() { id } else { org };
        let mut pairs = vec![("org-id", Value::from(id))];
        if !org.is_empty() {
            pairs.push(("org-name", org.into()));
        }
        pairs.push(("login", "rpk".into()));
        out.push(Suggestion {
            type_id: REDPANDA_CLOUD.into(),
            name: slug(label, REDPANDA_CLOUD),
            label: label.to_string(),
            origin: "rpk",
            current: rpk.current_cloud_auth_org_id == id,
            settings: settings(&pairs),
        });
    }
    Ok(out)
}

/// `Acme Corp.` → `acme-corp`; `fallback` when nothing is left.
fn slug(s: &str, fallback: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
    }
    let out = out.trim_end_matches('-');
    if out.is_empty() {
        fallback.to_string()
    } else {
        out.to_string()
    }
}

/// The profiles of an AWS config file (`[default]`, `[profile NAME]`)
/// no msk provider covers, with their region.
fn aws_profiles(config: &Config, text: &str) -> Vec<Suggestion> {
    let mut profiles: Vec<(String, Option<String>)> = Vec::new();
    let mut section: Option<usize> = None;
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(header) = line.strip_prefix('[').and_then(|l| l.strip_suffix(']')) {
            let header = header.trim();
            let name = if header == "default" {
                Some(header)
            } else {
                header
                    .strip_prefix("profile ")
                    .map(str::trim)
                    .filter(|n| !n.is_empty())
            };
            section = name.map(|n| match profiles.iter().position(|(p, _)| p == n) {
                Some(i) => i,
                None => {
                    profiles.push((n.to_string(), None));
                    profiles.len() - 1
                }
            });
            continue;
        }
        if let (Some(i), Some((k, v))) = (section, line.split_once('='))
            && k.trim() == "region"
            && !v.trim().is_empty()
        {
            profiles[i].1 = Some(v.trim().to_string());
        }
    }
    profiles
        .into_iter()
        .filter(|(p, _)| {
            !configured(config, MSK)
                .any(|m| setting(m, "profile").unwrap_or("default") == p.as_str())
        })
        .map(|(p, region)| {
            let mut pairs = vec![("profile", Value::from(p.as_str()))];
            if let Some(r) = region {
                pairs.push(("regions", Value::Sequence(vec![r.into()])));
            }
            Suggestion {
                type_id: MSK.into(),
                name: format!("aws-{}", slug(&p, "profile")),
                label: p.clone(),
                origin: "aws",
                current: p == "default",
                settings: settings(&pairs),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests;
