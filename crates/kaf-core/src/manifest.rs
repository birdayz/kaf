//! Manifests for `kaf apply -f` / `kaf delete -f` (RFC 0011, issue #6).
//! 
//! ## What
//!
//! Declarative creation and updating of Kafka resources (Topics, ACLs, Consumer Groups)
//! from YAML/JSON manifests via `kaf apply -f FILE` and `kaf delete -f FILE`.
//! 
//! ## Why
//!
//! Enables automated/CI workflows and pipeline integration for managing Kafka resources,
//! replacing ad-hoc `topic create`/`acl create` commands with declarative, version-controlled
//! manifests that round-trip through get/describe `-o yaml` output.
//!
//! A manifest file is YAML (JSON works too: it is a YAML subset) with one or
//! more documents separated by `---`. Each document is either in the
//! kubectl-style shape
//!
//! ```yaml
//! apiVersion: kaf/v1
//! kind: Topic
//! metadata:
//!   name: orders
//! spec:
//!   partitions: 3
//!   replicationFactor: 1
//!   configs:
//!     retention.ms: "604800000"
//! ```
//!
//! or the flat shape kaf itself prints with `-o yaml`, so get/describe output
//! feeds straight back into apply:
//!
//! ```yaml
//! name: orders            # `kaf topics -o yaml` / `kaf topic describe orders -o yaml`
//! partitions: 3
//! replication_factor: 1
//! ```
//!
//! Kinds: `Topic`, `Acl` and `ConsumerGroup` (also `Group`). A top-level list
//! and `{kind: List, items: [...]}` are accepted. Parsing and validation live
//! here, shared by every front end; applying a manifest is a front-end job
//! (it needs a client, confirmations and output).

use std::collections::BTreeSet;
use std::str::FromStr;

use serde::Deserialize;
use serde_yaml_ng::{Mapping, Value};

use crate::client::{AclBinding, AclOperation, AclPatternType, AclPermissionType, AclResourceType};
use crate::topics::{is_config_name, parse_config_pair};

#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    /// Invalid user input, caught before any request.
    #[error("{0}")]
    Invalid(String),
}

type Result<T> = std::result::Result<T, ManifestError>;

fn invalid(msg: impl Into<String>) -> ManifestError {
    ManifestError::Invalid(msg.into())
}

/// One thing a manifest asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Manifest {
    Topic(TopicManifest),
    Acl(AclBinding),
    ConsumerGroup(GroupManifest),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicManifest {
    pub name: String,
    /// `None` = broker default on create, unchanged on apply.
    pub partitions: Option<i32>,
    /// `None` = broker default on create, unchanged on apply.
    pub replication_factor: Option<i16>,
    /// Topic config overrides to set (never pruned: apply does not remove
    /// configs it does not name).
    pub configs: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupManifest {
    pub name: String,
    /// Committed offsets to set. Empty means "the group should exist"; Kafka
    /// has no empty-group creation, so applying that to a missing group is
    /// an error at apply time (the parser accepts it so `kaf groups -o yaml`
    /// round-trips).
    pub offsets: Vec<GroupOffset>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
}

impl Manifest {
    /// `Topic`, `Acl` or `ConsumerGroup`.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Topic(_) => "Topic",
            Self::Acl(_) => "Acl",
            Self::ConsumerGroup(_) => "ConsumerGroup",
        }
    }

    /// Topic or group name; for an ACL, the binding in words.
    pub fn name(&self) -> String {
        match self {
            Self::Topic(t) => t.name.clone(),
            Self::Acl(b) => b.describe(),
            Self::ConsumerGroup(g) => g.name.clone(),
        }
    }

    /// `topic/orders`, `acl/User:alice …`, `consumergroup/billing` -- the
    /// `-o name` label, kubectl style.
    pub fn name_ref(&self) -> String {
        let kind = match self {
            Self::Topic(_) => "topic",
            Self::Acl(_) => "acl",
            Self::ConsumerGroup(_) => "consumergroup",
        };
        format!("{kind}/{}", self.name())
    }
}

/// Parses every document in `text` (YAML or JSON).
pub fn parse_manifests(text: &str) -> Result<Vec<Manifest>> {
    let mut out = Vec::new();
    let mut doc_no = 0usize;
    for doc in serde_yaml_ng::Deserializer::from_str(text) {
        let value = Value::deserialize(doc).map_err(|e| invalid(format!("invalid YAML: {e}")))?;
        if matches!(value, Value::Null) {
            continue;
        }
        doc_no += 1;
        parse_value(&value, doc_no, &mut out)?;
    }
    if out.is_empty() {
        return Err(invalid(
            "no manifests found: the file is empty or contains only empty documents",
        ));
    }
    Ok(out)
}

fn parse_value(value: &Value, doc: usize, out: &mut Vec<Manifest>) -> Result<()> {
    let ctx = format!("document {doc}");
    match value {
        Value::Sequence(items) => {
            for item in items {
                parse_value(item, doc, out)?;
            }
            Ok(())
        }
        Value::Mapping(map) => parse_mapping(map, &ctx, out),
        other => Err(invalid(format!(
            "{ctx}: expected a manifest mapping with a kind (Topic, Acl, ConsumerGroup), got {}",
            type_name(other)
        ))),
    }
}

fn type_name(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Sequence(_) => "a list",
        Value::Mapping(_) => "a mapping",
        Value::Tagged(_) => "a tagged value",
    }
}

fn get<'a>(map: &'a Mapping, keys: &[&str]) -> Option<&'a Value> {
    keys.iter()
        .find_map(|k| map.get(Value::String((*k).to_string())))
}

fn has(map: &Mapping, keys: &[&str]) -> bool {
    get(map, keys).is_some()
}

fn as_mapping<'a>(value: &'a Value, ctx: &str, what: &str) -> Result<&'a Mapping> {
    match value {
        Value::Mapping(m) => Ok(m),
        other => Err(invalid(format!(
            "{ctx}: {what} must be a mapping, got {}",
            type_name(other)
        ))),
    }
}

fn as_str<'a>(value: &'a Value, ctx: &str, what: &str) -> Result<&'a str> {
    match value {
        Value::String(s) => Ok(s),
        other => Err(invalid(format!(
            "{ctx}: {what} must be a string, got {}",
            type_name(other)
        ))),
    }
}

fn as_i64(value: &Value, ctx: &str, what: &str) -> Result<i64> {
    match value {
        Value::Number(n) => n
            .as_i64()
            .ok_or_else(|| invalid(format!("{ctx}: {what} must be an integer, got {n}"))),
        Value::String(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| invalid(format!("{ctx}: {what} must be an integer, got {s:?}"))),
        other => Err(invalid(format!(
            "{ctx}: {what} must be an integer, got {}",
            type_name(other)
        ))),
    }
}

fn scalar_string(value: &Value, ctx: &str, what: &str) -> Result<String> {
    match value {
        Value::String(s) => Ok(s.clone()),
        Value::Number(n) => Ok(n.to_string()),
        Value::Bool(b) => Ok(b.to_string()),
        other => Err(invalid(format!(
            "{ctx}: {what} must be a string or number, got {}",
            type_name(other)
        ))),
    }
}

const ACL_KEYS: &[&str] = &[
    "resource_type",
    "resourceType",
    "resource_name",
    "resourceName",
    "permission_type",
    "permissionType",
    "permission",
];

fn parse_mapping(map: &Mapping, ctx: &str, out: &mut Vec<Manifest>) -> Result<()> {
    if let Some(v) = get(map, &["apiVersion", "api_version"]) {
        let version = as_str(v, ctx, "apiVersion")?;
        if version != "kaf/v1" {
            return Err(invalid(format!(
                "{ctx}: unsupported apiVersion {version:?}; use \"kaf/v1\""
            )));
        }
    }
    if let Some(kind_v) = get(map, &["kind"]) {
        let kind = as_str(kind_v, ctx, "kind")?;
        return parse_kind(map, kind, ctx, out);
    }
    // Flat forms: the shapes `-o yaml` prints.
    if has(map, &["items"]) {
        let items = get(map, &["items"]).expect("checked");
        let seq = match items {
            Value::Sequence(s) => s,
            other => {
                return Err(invalid(format!(
                    "{ctx}: items must be a list, got {}",
                    type_name(other)
                )));
            }
        };
        for item in seq {
            parse_value(item, doc_of(ctx), out)?;
        }
        return Ok(());
    }
    if has(map, ACL_KEYS) && has(map, &["principal"]) {
        out.push(Manifest::Acl(parse_acl_binding(map, ctx)?));
        return Ok(());
    }
    if is_group_flat(map) {
        out.push(Manifest::ConsumerGroup(parse_group_flat(map, ctx)?));
        return Ok(());
    }
    if has(map, &["name"]) {
        out.push(Manifest::Topic(parse_topic_fields(map, None, ctx)?));
        return Ok(());
    }
    Err(invalid(format!(
        "{ctx}: unrecognized manifest; expected a kind (Topic, Acl, ConsumerGroup), \
         or the flat form of `kaf topics -o yaml`, `kaf topic describe -o yaml`, \
         `kaf groups -o yaml` or `kaf acls -o yaml`"
    )))
}

fn doc_of(ctx: &str) -> usize {
    ctx.split_whitespace()
        .nth(1)
        .and_then(|n| n.parse().ok())
        .unwrap_or(1)
}

fn normalized_kind(kind: &str) -> String {
    kind.trim().to_ascii_lowercase().replace(['-', '_'], "")
}

fn parse_kind(map: &Mapping, kind: &str, ctx: &str, out: &mut Vec<Manifest>) -> Result<()> {
    let norm = normalized_kind(kind);
    match norm.as_str() {
        "topic" => {
            let (name, spec) = name_and_spec(map, ctx, "Topic", true)?;
            out.push(Manifest::Topic(parse_topic_fields(spec, name, ctx)?));
            Ok(())
        }
        "acl" | "aclbindings" => {
            let Some(spec_v) = get(map, &["spec"]) else {
                // Flat ACL with a kind is fine too.
                out.push(Manifest::Acl(parse_acl_binding(map, ctx)?));
                return Ok(());
            };
            let spec = as_mapping(spec_v, ctx, "spec")?;
            if let Some(acls) = get(spec, &["acls", "bindings"]) {
                let seq = match acls {
                    Value::Sequence(s) => s,
                    other => {
                        return Err(invalid(format!(
                            "{ctx}: spec.acls must be a list, got {}",
                            type_name(other)
                        )));
                    }
                };
                if seq.is_empty() {
                    return Err(invalid(format!("{ctx}: spec.acls is empty")));
                }
                for item in seq {
                    let m = as_mapping(item, ctx, "each ACL in spec.acls")?;
                    out.push(Manifest::Acl(parse_acl_binding(m, ctx)?));
                }
                return Ok(());
            }
            out.push(Manifest::Acl(parse_acl_binding(spec, ctx)?));
            Ok(())
        }
        "consumergroup" | "group" => {
            let (name, spec) = name_and_spec(map, ctx, "ConsumerGroup", true)?;
            out.push(Manifest::ConsumerGroup(parse_group_fields(
                spec, name, ctx,
            )?));
            Ok(())
        }
        "topiclist" | "acllist" | "consumergrouplist" | "grouplist" | "list" => {
            let Some(items) = get(map, &["items"]) else {
                return Err(invalid(format!("{ctx}: kind {kind} needs an items list")));
            };
            let seq = match items {
                Value::Sequence(s) => s,
                other => {
                    return Err(invalid(format!(
                        "{ctx}: items must be a list, got {}",
                        type_name(other)
                    )));
                }
            };
            for item in seq {
                parse_value(item, doc_of(ctx), out)?;
            }
            Ok(())
        }
        other => Err(invalid(format!(
            "{ctx}: unknown kind {kind:?}; supported kinds are Topic, Acl and ConsumerGroup \
             (got normalized {other:?})"
        ))),
    }
}

/// `(metadata.name, spec mapping or the whole mapping when there is no spec)`.
fn name_and_spec<'a>(
    map: &'a Mapping,
    ctx: &str,
    kind: &str,
    name_required: bool,
) -> Result<(Option<String>, &'a Mapping)> {
    let mut name = None;
    if let Some(meta) = get(map, &["metadata"]) {
        let meta = as_mapping(meta, ctx, "metadata")?;
        if let Some(n) = get(meta, &["name"]) {
            name = Some(as_str(n, ctx, "metadata.name")?.to_string());
        }
    }
    if name_required && name.is_none() && !has(map, &["name"]) {
        return Err(invalid(format!(
            "{ctx}: {kind} manifest needs metadata.name"
        )));
    }
    if let Some(spec) = get(map, &["spec"]) {
        if matches!(spec, Value::Null) {
            return Ok((name, map));
        }
        Ok((name, as_mapping(spec, ctx, "spec")?))
    } else {
        Ok((name, map))
    }
}

fn parse_topic_fields(
    map: &Mapping,
    name_override: Option<String>,
    ctx: &str,
) -> Result<TopicManifest> {
    let name = match (name_override, get(map, &["name"])) {
        (Some(meta), Some(other)) => {
            let other = as_str(other, ctx, "name")?;
            if meta != other {
                return Err(invalid(format!(
                    "{ctx}: metadata.name {meta:?} and name {other:?} differ"
                )));
            }
            meta
        }
        (Some(meta), None) => meta,
        (None, Some(n)) => as_str(n, ctx, "name")?.to_string(),
        (None, None) => {
            return Err(invalid(format!("{ctx}: Topic manifest needs a name")));
        }
    };
    if name.trim().is_empty() {
        return Err(invalid(format!("{ctx}: topic name must not be empty")));
    }

    let partitions = match get(map, &["partitions"]) {
        None => None,
        Some(Value::Sequence(items)) => {
            if items.is_empty() {
                return Err(invalid(format!(
                    "{ctx}: partitions list of topic {name} is empty"
                )));
            }
            Some(items.len() as i32)
        }
        Some(v) => {
            let n = as_i64(v, ctx, "partitions")?;
            if n < 1 {
                return Err(invalid(format!(
                    "{ctx}: partitions of topic {name} must be at least 1, got {n}"
                )));
            }
            Some(i32::try_from(n).map_err(|_| {
                invalid(format!(
                    "{ctx}: partitions of topic {name} is out of range: {n}"
                ))
            })?)
        }
    };

    let replication_factor = match get(
        map,
        &[
            "replicationFactor",
            "replication_factor",
            "replication-factor",
            "replicas",
        ],
    ) {
        None => None,
        Some(v) => {
            let n = as_i64(v, ctx, "replicationFactor")?;
            if n < 1 {
                return Err(invalid(format!(
                    "{ctx}: replicationFactor of topic {name} must be at least 1, got {n}"
                )));
            }
            Some(i16::try_from(n).map_err(|_| {
                invalid(format!(
                    "{ctx}: replicationFactor of topic {name} is out of range: {n}"
                ))
            })?)
        }
    };

    let mut configs = match get(map, &["configs"]) {
        None => Vec::new(),
        Some(v) => parse_configs(v, ctx, &name)?,
    };
    if matches!(get(map, &["compact"]), Some(Value::Bool(true))) {
        if configs.iter().any(|(k, _)| k == "cleanup.policy") {
            return Err(invalid(format!(
                "{ctx}: spec.compact conflicts with configs.cleanup.policy in topic {name}; use one of them"
            )));
        }
        configs.push(("cleanup.policy".into(), "compact".into()));
    }
    check_config_duplicates(&configs, ctx, &name)?;

    Ok(TopicManifest {
        name,
        partitions,
        replication_factor,
        configs,
    })
}

fn parse_configs(value: &Value, ctx: &str, topic: &str) -> Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    match value {
        Value::Mapping(map) => {
            for (k, v) in map {
                let k = match k {
                    Value::String(s) => s.clone(),
                    other => {
                        return Err(invalid(format!(
                            "{ctx}: config names in topic {topic} must be strings, got {}",
                            type_name(other)
                        )));
                    }
                };
                if !is_config_name(&k) {
                    return Err(invalid(format!(
                        "{ctx}: invalid config name {k:?} in topic {topic}; names look like retention.ms"
                    )));
                }
                if matches!(v, Value::Null) {
                    return Err(invalid(format!(
                        "{ctx}: config {k} of topic {topic} has no value; \
                         to remove an override use `kaf topic rm-config {topic} {k}`"
                    )));
                }
                let value = scalar_string(v, ctx, &format!("config {k}"))?;
                out.push((k, value));
            }
        }
        Value::Sequence(items) => {
            for item in items {
                match item {
                    Value::String(s) => {
                        out.push(parse_config_pair(s).map_err(|e| {
                            invalid(format!("{ctx}: config of topic {topic}: {e}"))
                        })?);
                    }
                    Value::Mapping(entry) => {
                        // The `describe -o yaml` config entries.
                        let Some(name_v) = get(entry, &["name"]) else {
                            return Err(invalid(format!(
                                "{ctx}: a config entry of topic {topic} needs a name"
                            )));
                        };
                        let name = as_str(name_v, ctx, "config name")?.to_string();
                        if !is_config_name(&name) {
                            return Err(invalid(format!(
                                "{ctx}: invalid config name {name:?} in topic {topic}"
                            )));
                        }
                        if let Some(source) = get(entry, &["source"]) {
                            // Only topic overrides round-trip as desired state;
                            // broker defaults apply themselves.
                            let source = as_str(source, ctx, "config source")?;
                            if source != "topic" {
                                continue;
                            }
                        }
                        if matches!(get(entry, &["is_sensitive"]), Some(Value::Bool(true))) {
                            continue;
                        }
                        match get(entry, &["value"]) {
                            Some(Value::Null) | None => continue,
                            Some(v) => {
                                let value = scalar_string(v, ctx, &format!("config {name}"))?;
                                out.push((name, value));
                            }
                        }
                    }
                    other => {
                        return Err(invalid(format!(
                            "{ctx}: configs of topic {topic} must be a mapping, \
                             a list of KEY=VALUE strings or a list of name/value entries, got {}",
                            type_name(other)
                        )));
                    }
                }
            }
        }
        other => {
            return Err(invalid(format!(
                "{ctx}: configs of topic {topic} must be a mapping or a list, got {}",
                type_name(other)
            )));
        }
    }
    Ok(out)
}

fn check_config_duplicates(configs: &[(String, String)], ctx: &str, topic: &str) -> Result<()> {
    let mut seen = BTreeSet::new();
    for (k, _) in configs {
        if !seen.insert(k.clone()) {
            return Err(invalid(format!(
                "{ctx}: config {k} of topic {topic} is given more than once"
            )));
        }
    }
    Ok(())
}

fn is_group_flat(map: &Mapping) -> bool {
    // `kaf groups -o yaml` rows and `kaf group describe -o yaml`.
    has(map, &["group_type", "groupType"])
        || (has(map, &["state"]) && has(map, &["members"]) && !has(map, &["partitions"]))
}

fn parse_group_flat(map: &Mapping, ctx: &str) -> Result<GroupManifest> {
    let g = parse_group_fields(map, None, ctx)?;
    if g.name.is_empty() {
        return Err(invalid(format!(
            "{ctx}: ConsumerGroup manifest needs a name"
        )));
    }
    Ok(g)
}

fn parse_group_fields(
    map: &Mapping,
    name_override: Option<String>,
    ctx: &str,
) -> Result<GroupManifest> {
    let name = match (name_override, get(map, &["name"])) {
        (Some(meta), Some(other)) => {
            let other = as_str(other, ctx, "name")?;
            if meta != other {
                return Err(invalid(format!(
                    "{ctx}: metadata.name {meta:?} and name {other:?} differ"
                )));
            }
            meta
        }
        (Some(meta), None) => meta,
        (None, Some(n)) => as_str(n, ctx, "name")?.to_string(),
        (None, None) => String::new(),
    };
    if name.trim().is_empty() {
        return Err(invalid(format!(
            "{ctx}: ConsumerGroup manifest needs a name"
        )));
    }
    let offsets = match get(map, &["offsets"]) {
        None => Vec::new(),
        Some(v) => parse_group_offsets(v, ctx, &name)?,
    };
    Ok(GroupManifest { name, offsets })
}

fn parse_group_offsets(value: &Value, ctx: &str, group: &str) -> Result<Vec<GroupOffset>> {
    let mut out = Vec::new();
    match value {
        Value::Sequence(items) => {
            for item in items {
                let entry = as_mapping(item, ctx, "each offset")?;
                let Some(topic_v) = get(entry, &["topic"]) else {
                    return Err(invalid(format!(
                        "{ctx}: an offset of group {group} needs a topic"
                    )));
                };
                let topic = as_str(topic_v, ctx, "offset topic")?.to_string();
                let Some(part_v) = get(entry, &["partition"]) else {
                    return Err(invalid(format!(
                        "{ctx}: an offset of group {group} on {topic} needs a partition"
                    )));
                };
                let partition = as_i64(part_v, ctx, "offset partition")?;
                let offset = match get(entry, &["offset", "committed"]) {
                    Some(Value::Null) | None => continue,
                    Some(v) => as_i64(v, ctx, "offset")?,
                };
                push_offset(&mut out, topic, partition, offset, ctx, group)?;
            }
        }
        Value::Mapping(map) => {
            for (k, v) in map {
                let k = as_str(k, ctx, "offset key")?;
                if let Some((topic, part)) = k.split_once('/') {
                    let partition = part.trim().parse::<i64>().map_err(|_| {
                        invalid(format!(
                            "{ctx}: invalid partition in offset key {k:?} of group {group}"
                        ))
                    })?;
                    push_offset(
                        &mut out,
                        topic.to_string(),
                        partition,
                        as_i64(v, ctx, "offset")?,
                        ctx,
                        group,
                    )?;
                } else {
                    // {topic: {partition: offset}}
                    let per = as_mapping(v, ctx, "offsets of a topic")?;
                    for (p, o) in per {
                        let p = as_str(p, ctx, "offset partition")?;
                        let partition = p.trim().parse::<i64>().map_err(|_| {
                            invalid(format!(
                                "{ctx}: invalid partition {p:?} for topic {k} in group {group}"
                            ))
                        })?;
                        push_offset(
                            &mut out,
                            k.to_string(),
                            partition,
                            as_i64(o, ctx, "offset")?,
                            ctx,
                            group,
                        )?;
                    }
                }
            }
        }
        other => {
            return Err(invalid(format!(
                "{ctx}: offsets of group {group} must be a list or a mapping, got {}",
                type_name(other)
            )));
        }
    }
    out.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
    Ok(out)
}

fn push_offset(
    out: &mut Vec<GroupOffset>,
    topic: String,
    partition: i64,
    offset: i64,
    ctx: &str,
    group: &str,
) -> Result<()> {
    if topic.trim().is_empty() {
        return Err(invalid(format!(
            "{ctx}: an offset of group {group} has an empty topic"
        )));
    }
    if !(0..=i32::MAX as i64).contains(&partition) {
        return Err(invalid(format!(
            "{ctx}: invalid partition {partition} for {topic} in group {group}"
        )));
    }
    if offset < 0 {
        return Err(invalid(format!(
            "{ctx}: offset of {topic}/{partition} in group {group} must not be negative, got {offset}"
        )));
    }
    if out
        .iter()
        .any(|o| o.topic == topic && o.partition == partition as i32)
    {
        return Err(invalid(format!(
            "{ctx}: offset of {topic}/{partition} in group {group} is given more than once"
        )));
    }
    out.push(GroupOffset {
        topic,
        partition: partition as i32,
        offset,
    });
    Ok(())
}

fn acl_get<'a>(map: &'a Mapping, keys: &[&str]) -> Option<&'a Value> {
    get(map, keys)
}

fn parse_acl_binding(map: &Mapping, ctx: &str) -> Result<AclBinding> {
    let resource_type = match acl_get(map, &["resource_type", "resourceType"]) {
        Some(v) => AclResourceType::from_str(as_str(v, ctx, "resource_type")?)
            .map_err(|e| invalid(format!("{ctx}: {e}")))?,
        None => AclResourceType::Topic,
    };
    let resource_name = match acl_get(map, &["resource_name", "resourceName", "name"]) {
        Some(v) => as_str(v, ctx, "resource_name")?.to_string(),
        None if resource_type == AclResourceType::Cluster => "kafka-cluster".to_string(),
        None => {
            return Err(invalid(format!(
                "{ctx}: ACL manifest needs a resource_name (or resourceName)"
            )));
        }
    };
    let pattern_type = match acl_get(map, &["pattern_type", "patternType"]) {
        Some(v) => AclPatternType::from_str(as_str(v, ctx, "pattern_type")?)
            .map_err(|e| invalid(format!("{ctx}: {e}")))?,
        None => AclPatternType::Literal,
    };
    let principal = match acl_get(map, &["principal"]) {
        Some(v) => as_str(v, ctx, "principal")?.to_string(),
        None => {
            return Err(invalid(format!(
                "{ctx}: ACL manifest needs a principal, e.g. User:alice"
            )));
        }
    };
    let host = match acl_get(map, &["host"]) {
        Some(v) => as_str(v, ctx, "host")?.to_string(),
        None => "*".to_string(),
    };
    let operation = match acl_get(map, &["operation"]) {
        Some(v) => AclOperation::from_str(as_str(v, ctx, "operation")?)
            .map_err(|e| invalid(format!("{ctx}: {e}")))?,
        None => {
            return Err(invalid(format!(
                "{ctx}: ACL manifest needs an operation (read, write, describe, ...)"
            )));
        }
    };
    let permission_type = match acl_get(map, &["permission_type", "permissionType", "permission"]) {
        Some(v) => AclPermissionType::from_str(as_str(v, ctx, "permission_type")?)
            .map_err(|e| invalid(format!("{ctx}: {e}")))?,
        None => AclPermissionType::Allow,
    };

    let binding = AclBinding {
        resource_type,
        resource_name,
        pattern_type,
        principal,
        host,
        operation,
        permission_type,
    };
    binding
        .validate()
        .map_err(|e| invalid(format!("{ctx}: {e}")))?;
    Ok(binding)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(text: &str) -> Manifest {
        let mut v = parse_manifests(text).unwrap();
        assert_eq!(v.len(), 1, "{text}");
        v.remove(0)
    }

    #[test]
    fn kubectl_style_topic() {
        let m = one(
            "apiVersion: kaf/v1\nkind: Topic\nmetadata:\n  name: orders\nspec:\n  partitions: 3\n  replicationFactor: 1\n  configs:\n    retention.ms: \"604800000\"\n    cleanup.policy: compact\n",
        );
        assert_eq!(
            m,
            Manifest::Topic(TopicManifest {
                name: "orders".into(),
                partitions: Some(3),
                replication_factor: Some(1),
                configs: vec![
                    ("retention.ms".into(), "604800000".into()),
                    ("cleanup.policy".into(), "compact".into()),
                ],
            })
        );
    }

    #[test]
    fn json_is_yaml_and_multiple_documents() {
        let text = "---\n{\"apiVersion\":\"kaf/v1\",\"kind\":\"Topic\",\"metadata\":{\"name\":\"a\"},\"spec\":{\"partitions\":2}}\n---\nkind: Acl\nspec:\n  resource_type: topic\n  resource_name: a\n  principal: User:alice\n  operation: read\n---\nkind: ConsumerGroup\nmetadata:\n  name: billing\nspec:\n  offsets:\n    - topic: a\n      partition: 0\n      offset: 42\n";
        let v = parse_manifests(text).unwrap();
        assert_eq!(v.len(), 3);
        assert_eq!(v[0].kind(), "Topic");
        assert_eq!(v[1].kind(), "Acl");
        assert_eq!(
            v[2],
            Manifest::ConsumerGroup(GroupManifest {
                name: "billing".into(),
                offsets: vec![GroupOffset {
                    topic: "a".into(),
                    partition: 0,
                    offset: 42,
                }],
            })
        );
    }

    #[test]
    fn describe_output_round_trips() {
        // Shape of `kaf topic describe orders -o yaml` (non-default configs
        // only in the default view; --all-configs would add defaults, which
        // the parser drops by source).
        let m = one(
            "name: orders\ntopic_id: AAEC\nis_internal: false\nreplication_factor: 1\npartitions:\n- partition: 0\n  leader: 1\n  replicas: [1]\n  isr: [1]\napproximate_records: 3\nconfigs:\n- name: retention.ms\n  value: \"1000\"\n  source: topic\n  is_default: false\n  is_sensitive: false\n  read_only: false\n- name: segment.bytes\n  value: \"1073741824\"\n  source: default\n  is_default: true\n  is_sensitive: false\n  read_only: false\nconsumer_groups: []\n",
        );
        assert_eq!(
            m,
            Manifest::Topic(TopicManifest {
                name: "orders".into(),
                partitions: Some(1),
                replication_factor: Some(1),
                configs: vec![("retention.ms".into(), "1000".into())],
            })
        );
    }

    #[test]
    fn list_outputs_round_trip() {
        // `kaf topics -o yaml`
        let v = parse_manifests(
            "- name: a\n  partitions: 2\n  replication_factor: 1\n  uneven_replication: false\n  is_internal: false\n- name: b\n  partitions: 1\n  replication_factor: 1\n  uneven_replication: false\n  is_internal: false\n",
        )
        .unwrap();
        assert_eq!(v.len(), 2);
        assert!(matches!(&v[1], Manifest::Topic(t) if t.name == "b" && t.partitions == Some(1)));

        // `kaf acls -o yaml`
        let v = parse_manifests(
            "- resource_type: topic\n  resource_name: a\n  pattern_type: literal\n  principal: User:alice\n  host: '*'\n  operation: read\n  permission_type: allow\n",
        )
        .unwrap();
        assert_eq!(v.len(), 1);
        assert!(matches!(&v[0], Manifest::Acl(b) if b.principal == "User:alice"));

        // `kaf groups -o yaml` (rows without offsets: existence only)
        let v = parse_manifests(
            "- name: billing\n  state: Empty\n  type: classic\n  members: 0\n  coordinator: 1\n",
        )
        .unwrap();
        assert_eq!(
            v[0],
            Manifest::ConsumerGroup(GroupManifest {
                name: "billing".into(),
                offsets: Vec::new(),
            })
        );
    }

    #[test]
    fn acl_camel_case_and_list_spec() {
        let m = one(
            "kind: Acl\nspec:\n  resourceType: topic\n  resourceName: orders\n  principal: User:svc\n  operation: write\n",
        );
        assert_eq!(
            m,
            Manifest::Acl(AclBinding {
                resource_type: AclResourceType::Topic,
                resource_name: "orders".into(),
                pattern_type: AclPatternType::Literal,
                principal: "User:svc".into(),
                host: "*".into(),
                operation: AclOperation::Write,
                permission_type: AclPermissionType::Allow,
            })
        );
        let v = parse_manifests(
            "kind: Acl\nspec:\n  acls:\n  - resource_type: group\n    resource_name: billing\n    principal: User:svc\n    operation: read\n",
        )
        .unwrap();
        assert_eq!(v.len(), 1);
    }

    #[test]
    fn group_describe_output_skips_uncommitted_partitions() {
        let m = one(
            "name: billing\nstate: Empty\ngroup_type: classic\nprotocol_type: consumer\nmembers: []\noffsets:\n- topic: orders\n  partition: 0\n  committed: 17\n- topic: orders\n  partition: 1\n  committed: null\n",
        );
        assert_eq!(
            m,
            Manifest::ConsumerGroup(GroupManifest {
                name: "billing".into(),
                offsets: vec![GroupOffset {
                    topic: "orders".into(),
                    partition: 0,
                    offset: 17,
                }],
            })
        );
    }

    #[test]
    fn invalid_manifests_are_rejected_with_document_numbers() {
        for (text, needle) in [
            ("kind: Widget\nmetadata:\n  name: x\n", "unknown kind"),
            (
                "apiVersion: v2\nkind: Topic\nmetadata:\n  name: x\n",
                "unsupported apiVersion",
            ),
            (
                "kind: Topic\nmetadata:\n  name: x\nspec:\n  partitions: 0\n",
                "at least 1",
            ),
            (
                "kind: Acl\nspec:\n  resource_name: t\n  principal: User:a\n  operation: any\n",
                "operation any cannot be created",
            ),
            ("", "no manifests"),
            ("a: [1,\n", "invalid YAML"),
            (
                "kind: ConsumerGroup\nmetadata:\n  name: g\nspec:\n  offsets:\n  - topic: t\n    partition: 0\n    offset: -1\n",
                "must not be negative",
            ),
        ] {
            let e = parse_manifests(text).unwrap_err().to_string();
            assert!(e.contains(needle), "{e} (for {text:?})");
            if needle != "no manifests" && needle != "invalid YAML" {
                assert!(e.starts_with("document "), "{e}");
            }
        }
    }

    #[test]
    fn compact_shortcut_and_duplicate_configs() {
        let m = one("kind: Topic\nmetadata:\n  name: t\nspec:\n  compact: true\n");
        assert_eq!(
            m,
            Manifest::Topic(TopicManifest {
                name: "t".into(),
                partitions: None,
                replication_factor: None,
                configs: vec![("cleanup.policy".into(), "compact".into())],
            })
        );
        let e = parse_manifests(
            "kind: Topic\nmetadata:\n  name: t\nspec:\n  compact: true\n  configs:\n    cleanup.policy: delete\n",
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("conflicts"), "{e}");
        let e = parse_manifests(
            "kind: Topic\nmetadata:\n  name: t\nspec:\n  configs: [\"a.b=1\", \"a.b=2\"]\n",
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("more than once"), "{e}");
    }

    #[test]
    fn list_kind_wraps_items() {
        let v = parse_manifests(
            "kind: List\nitems:\n- kind: Topic\n  metadata:\n    name: a\n- kind: Topic\n  metadata:\n    name: b\n",
        )
        .unwrap();
        assert_eq!(v.len(), 2);
    }
}
