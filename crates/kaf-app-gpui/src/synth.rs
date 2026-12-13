//! Synthetic consumer groups and Schema Registry for scale tests (5k+ groups,
//! 5k subjects, a group with thousands of partitions) and for screenshots
//! without a broker. Deterministic functions of (name, time) so refreshes
//! show believable movement, rebalances and growing lag of empty groups.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use serde_json::{Value, json};

use crate::model::*;

fn hash(s: &str) -> u64 {
    // FNV-1a
    let mut h = 0xcbf29ce484222325u64;
    for b in s.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

fn mix(mut x: u64) -> u64 {
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51afd7ed558ccd);
    x ^= x >> 33;
    x = x.wrapping_mul(0xc4ceb9fe1a85ec53);
    x ^ (x >> 33)
}

fn unit(x: u64) -> f64 {
    (mix(x) >> 11) as f64 / (1u64 << 53) as f64
}

const TEAMS: &[&str] = &[
    "payments",
    "orders",
    "checkout",
    "inventory",
    "shipping",
    "identity",
    "search",
    "billing",
    "fraud",
    "catalog",
    "pricing",
    "notifications",
    "analytics",
    "ledger",
    "risk",
    "growth",
];
const SVCS: &[&str] = &[
    "indexer",
    "projector",
    "notifier",
    "sink",
    "enricher",
    "router",
    "archiver",
    "scorer",
    "mailer",
    "exporter",
    "reconciler",
    "aggregator",
];

#[derive(Clone, Debug)]
pub struct GroupSpec {
    pub name: String,
    pub kind: &'static str,
    pub topics: Vec<(String, i32)>,
    pub members: u32,
    pub base_lag: f64,
    pub period: f64,
    pub phase: f64,
    pub empty: bool,
    pub seed: u64,
}

pub struct SynthGroups {
    pub groups: Vec<GroupSpec>,
}

pub fn build_groups(n: usize) -> SynthGroups {
    let mut groups = Vec::with_capacity(n + 4);
    // Fixed, recognizable groups first (also used by tests and screenshots).
    let mk = |name: &str,
              kind: &'static str,
              topics: &[(&str, i32)],
              members: u32,
              base: f64,
              empty: bool| {
        let seed = hash(name);
        GroupSpec {
            name: name.into(),
            kind,
            topics: topics.iter().map(|(t, p)| (t.to_string(), *p)).collect(),
            members,
            base_lag: base,
            period: 40.0 + unit(seed) * 80.0,
            phase: unit(seed ^ 1) * std::f64::consts::TAU,
            empty,
            seed,
        }
    };
    groups.push(mk(
        "orders-projector",
        "consumer",
        &[("orders", 24)],
        6,
        42_000.0,
        false,
    ));
    groups.push(mk(
        "payments-settler",
        "classic",
        &[("payments.settled", 12), ("orders", 24)],
        4,
        1_800.0,
        false,
    ));
    groups.push(mk(
        "audit-archiver",
        "classic",
        &[("audit.log", 24)],
        0,
        310_000.0,
        true,
    ));
    groups.push(mk(
        "analytics-streams-app",
        "streams",
        &[("orders", 24)],
        3,
        9_500.0,
        false,
    ));
    groups.push(mk(
        "billing-share-workers",
        "share",
        &[("payments.settled", 12)],
        5,
        240.0,
        false,
    ));
    groups.push(mk(
        "connect-s3-sink",
        "connect",
        &[("orders", 24)],
        2,
        130.0,
        false,
    ));
    groups.push(mk(
        "huge-reprocessor",
        "classic",
        &[("clickstream.raw", 4000)],
        40,
        5_000_000.0,
        false,
    ));
    let mut i = 0u64;
    while groups.len() < n {
        i += 1;
        let team = TEAMS[(mix(i) % TEAMS.len() as u64) as usize];
        let svc = SVCS[(mix(i ^ 7) % SVCS.len() as u64) as usize];
        let name = format!("{team}-{svc}-{i}");
        let seed = hash(&name) ^ i;
        let r = unit(seed);
        let kind = if r < 0.78 {
            "classic"
        } else if r < 0.92 {
            "consumer"
        } else if r < 0.96 {
            "connect"
        } else if r < 0.98 {
            "streams"
        } else {
            "share"
        };
        let ntopics = 1 + (mix(seed ^ 3) % 3) as usize;
        let topics = (0..ntopics)
            .map(|k| {
                let t = TEAMS[(mix(seed ^ (10 + k as u64)) % TEAMS.len() as u64) as usize];
                let e = ["order", "payment", "user", "event", "audit", "click"]
                    [(mix(seed ^ (20 + k as u64)) % 6) as usize];
                (
                    format!("{t}.{e}.v{}", 1 + mix(seed ^ 30) % 3),
                    [1, 3, 6, 12, 24][(mix(seed ^ (40 + k as u64)) % 5) as usize],
                )
            })
            .collect();
        let empty = unit(seed ^ 5) < 0.12;
        groups.push(GroupSpec {
            name,
            kind,
            topics,
            members: if empty {
                0
            } else {
                1 + (mix(seed ^ 6) % 8) as u32
            },
            base_lag: 10f64.powf(unit(seed ^ 8) * 5.5),
            period: 30.0 + unit(seed ^ 9) * 120.0,
            phase: unit(seed ^ 10) * std::f64::consts::TAU,
            empty,
            seed,
        });
    }
    groups.sort_by(|a, b| a.name.cmp(&b.name));
    SynthGroups { groups }
}

impl GroupSpec {
    pub fn partitions(&self) -> u32 {
        self.topics.iter().map(|(_, p)| *p as u32).sum()
    }

    fn total_lag_at(&self, t: f64) -> i64 {
        if self.empty {
            // Nobody consumes: lag only grows.
            return (self.base_lag * (1.0 + t / 600.0)) as i64;
        }
        let wave = 0.65 + 0.35 * (t / self.period * std::f64::consts::TAU + self.phase).sin();
        let spike = if mix(self.seed ^ (t / 7.0) as u64).is_multiple_of(40) {
            4.0
        } else {
            1.0
        };
        (self.base_lag * wave * spike) as i64
    }

    fn state_at(&self, t: f64) -> &'static str {
        if self.empty {
            return "Empty";
        }
        let bucket = (t / 6.0) as u64;
        match mix(self.seed ^ bucket.wrapping_mul(31)) % 50 {
            0 => "PreparingRebalance",
            1 => "CompletingRebalance",
            _ => "Stable",
        }
    }
}

pub fn group_rows(sg: &SynthGroups, t: f64, deleted: &HashSet<String>) -> GroupsSnapshot {
    GroupsSnapshot {
        rows: sg
            .groups
            .iter()
            .filter(|g| !deleted.contains(&g.name))
            .map(|g| GroupRow {
                name: g.name.clone(),
                state: g.state_at(t).into(),
                kind: g.kind.into(),
                members: if g.empty { 0 } else { g.members },
                topics: g.topics.len() as u32,
                partitions: g.partitions(),
                coordinator: (g.seed % 3) as i32,
                stale: false,
                unavailable: None,
                lag: Some(g.total_lag_at(t)),
                history: (0..24)
                    .rev()
                    .map(|i| g.total_lag_at(t - f64::from(i) * 5.0) as f32)
                    .collect(),
            })
            .collect(),
        failures: Vec::new(),
        failed_brokers: Vec::new(),
        elapsed: Duration::from_millis(40 + (sg.groups.len() / 40) as u64),
    }
}

pub type Overrides = HashMap<(String, String, i32), Option<i64>>;

/// End offset of a synthetic partition at time t (grows ~ rate per second).
fn end_of(topic: &str, p: i32, t: f64) -> (i64, i64) {
    let h = hash(topic) ^ (p as u64).wrapping_mul(0x9e3779b97f4a7c15);
    let log_start = (unit(h) * 5_000.0) as i64;
    let base = 2_000_000 + (unit(h ^ 1) * 40_000_000.0) as i64;
    let rate = 20.0 + unit(h ^ 2) * 400.0;
    (log_start, base + (rate * t) as i64)
}

pub fn group_detail(sg: &SynthGroups, name: &str, t: f64, ov: &Overrides) -> Option<GroupDetail> {
    let g = sg.groups.iter().find(|g| g.name == name)?;
    let parts: Vec<(String, i32)> = g
        .topics
        .iter()
        .flat_map(|(tp, n)| (0..*n).map(move |p| (tp.clone(), p)))
        .collect();
    let total = g.total_lag_at(t) as f64;
    // Skewed weights: a few hot partitions.
    let weights: Vec<f64> = parts
        .iter()
        .map(|(tp, p)| {
            let r = unit(g.seed ^ hash(tp) ^ ((*p as u64) * 77));
            0.2 + r * r * 3.0
        })
        .collect();
    let wsum: f64 = weights.iter().sum();
    let members: Vec<MemberRow> = (0..if g.empty { 0 } else { g.members })
        .map(|i| MemberRow {
            member_id: format!(
                "{}-{:08x}",
                if g.kind == "consumer" {
                    "member"
                } else {
                    "consumer"
                },
                mix(g.seed ^ u64::from(i)) as u32
            ),
            client_id: format!("{}-{}", g.name.split('-').nth(1).unwrap_or("client"), i),
            host: format!(
                "/10.4.{}.{}",
                (mix(g.seed ^ 50 ^ u64::from(i)) % 8),
                10 + (mix(g.seed ^ 60 ^ u64::from(i)) % 200)
            ),
            instance_id: (g.kind == "consumer").then(|| format!("pod-{i}")),
            rack: Some(format!("az-{}", i % 3)),
            subscribed: Some(g.topics.iter().map(|(t, _)| t.clone()).collect()),
            assignment: if g.kind == "connect" {
                None
            } else {
                Some(Vec::new())
            },
        })
        .collect();
    let mut members = members;
    let mut offsets = Vec::with_capacity(parts.len());
    for (i, (tp, p)) in parts.iter().enumerate() {
        let (log_start, end) = end_of(tp, *p, t);
        let lag = ((total * weights[i] / wsum) as i64).min(end - log_start);
        let owner = if members.is_empty() {
            None
        } else {
            Some(i % members.len())
        };
        if let Some(o) = owner
            && let Some(asg) = members[o].assignment.as_mut()
        {
            match asg.iter_mut().find(|(t, _)| t == tp) {
                Some((_, ps)) => ps.push(*p),
                None => asg.push((tp.clone(), vec![*p])),
            }
        }
        let key = (g.name.clone(), tp.clone(), *p);
        let committed = match ov.get(&key) {
            Some(Some(c)) => Some(*c),
            Some(None) => None,
            None => Some(end - lag),
        };
        let lag = committed
            .map(|c| (end - c).max(0))
            .or(Some(end - log_start));
        offsets.push(OffsetRow {
            topic: tp.clone(),
            partition: *p,
            committed,
            log_start,
            end,
            lag,
            member: owner.map(|o| members[o].client_id.clone()),
            open_txn: unit(g.seed ^ (i as u64) ^ 99) < 0.01,
            error: None,
        });
    }
    let streams = (g.kind == "streams").then(|| StreamsInfo {
        topology_epoch: Some(3),
        subtopologies: vec![
            (
                "0".into(),
                g.topics.iter().map(|(t, _)| t.clone()).collect(),
            ),
            ("1".into(), vec![format!("{}-repartition", g.name)]),
        ],
        members: members
            .iter()
            .enumerate()
            .map(|(i, m)| {
                (
                    m.member_id.clone(),
                    (0..4).map(|k| format!("0_{}", i * 4 + k)).collect(),
                    vec![format!("1_{i}")],
                    Vec::new(),
                )
            })
            .collect(),
    });
    Some(GroupDetail {
        name: g.name.clone(),
        state: g.state_at(t).into(),
        kind: g.kind.into(),
        assignor: Some(if g.kind == "consumer" {
            "uniform".into()
        } else {
            "range".into()
        }),
        epoch: (g.kind == "consumer").then_some(14 + (t / 60.0) as i32),
        members,
        offsets,
        streams,
        warnings: Vec::new(),
        elapsed: Duration::from_millis(30 + parts.len() as u64 / 20),
        history: (0..90)
            .rev()
            .map(|i| g.total_lag_at(t - f64::from(i) * 3.0) as f32)
            .collect(),
    })
}

// ---- schemas -----------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct SynthSubject {
    pub name: String,
    pub format: &'static str,
    pub latest: i32,
    pub id: i32,
    pub refs: usize,
    pub deleted_versions: Vec<i32>,
    pub idx: usize,
}

pub struct SynthRegistry {
    pub subjects: Vec<SynthSubject>,
}

// Synthetic reference links use real subjects in the sample registry. Each
// format can import up to three distinct writers, all at their latest pin.
const IMPORTS: [(&str, &str, i32, i32); 6] = [
    ("customer.proto", "protobuf", 2, 120),
    ("money.avsc", "avro", 5, 130),
    ("money.proto", "protobuf", 1, 140),
    ("customer.avsc", "avro", 1, 150),
    ("address.proto", "protobuf", 1, 160),
    ("address.avsc", "avro", 1, 170),
];

fn imports(s: &SynthSubject) -> impl Iterator<Item = (&'static str, i32)> + '_ {
    IMPORTS
        .into_iter()
        .filter(|(_, ty, _, _)| *ty == s.format)
        .take(s.refs)
        .map(|(name, _, latest, _)| (name, latest))
}

pub fn build_registry(n: usize) -> SynthRegistry {
    let mut subjects = Vec::with_capacity(n);
    let ents = [
        "order", "payment", "customer", "invoice", "refund", "shipment", "session", "cart",
        "account", "price", "sku", "event",
    ];
    let verbs = [
        "created",
        "updated",
        "deleted",
        "snapshot",
        "changelog",
        "settled",
        "failed",
        "enriched",
    ];
    fn push(
        subjects: &mut Vec<SynthSubject>,
        name: String,
        format: &'static str,
        latest: i32,
        refs: usize,
        id: i32,
        dv: Vec<i32>,
    ) {
        let idx = subjects.len();
        subjects.push(SynthSubject {
            name,
            format,
            latest,
            id,
            refs,
            deleted_versions: dv,
            idx,
        });
    }
    push(
        &mut subjects,
        "orders-value".into(),
        "avro",
        3,
        1,
        103,
        vec![],
    );
    push(
        &mut subjects,
        "orders-key".into(),
        "avro",
        1,
        0,
        100,
        vec![],
    );
    push(
        &mut subjects,
        "payments.settled-value".into(),
        "protobuf",
        4,
        2,
        211,
        vec![2],
    );
    push(
        &mut subjects,
        "audit.log-value".into(),
        "json",
        2,
        0,
        305,
        vec![],
    );
    // Small demo registries may not include every reference target.
    subjects.truncate(n);
    let targets = &IMPORTS[..n.saturating_sub(subjects.len()).min(IMPORTS.len())];
    for s in &mut subjects {
        s.refs = s.refs.min(
            targets
                .iter()
                .filter(|(_, ty, _, _)| *ty == s.format)
                .count(),
        );
    }
    for &(name, format, latest, id) in targets {
        push(&mut subjects, name.into(), format, latest, 0, id, vec![]);
    }
    let mut i = 0u64;
    while subjects.len() < n {
        i += 1;
        let team = TEAMS[(mix(i) % TEAMS.len() as u64) as usize];
        let ent = ents[(mix(i ^ 3) % ents.len() as u64) as usize];
        let verb = verbs[(mix(i ^ 5) % verbs.len() as u64) as usize];
        let ctx = if i.is_multiple_of(25) {
            ":.staging:"
        } else {
            ""
        };
        let name = format!(
            "{ctx}{team}.{ent}.{verb}.{}-{}",
            i,
            if i.is_multiple_of(7) { "key" } else { "value" }
        );
        let r = unit(i ^ 0xabc);
        let format = if r < 0.7 {
            "avro"
        } else if r < 0.92 {
            "protobuf"
        } else {
            "json"
        };
        let latest = 1 + (mix(i ^ 11) % 8) as i32;
        let refs = if format != "json" && unit(i ^ 13) < 0.08 {
            1 + (mix(i ^ 14) % 3) as usize
        } else {
            0
        };
        let dv = if latest > 2 && unit(i ^ 15) < 0.05 {
            vec![latest - 1]
        } else {
            vec![]
        };
        push(
            &mut subjects,
            name,
            format,
            latest,
            refs,
            1000 + i as i32 * 10, // reserve distinct IDs for up to eight versions
            dv,
        );
    }
    subjects.sort_by(|a, b| a.name.cmp(&b.name));
    SynthRegistry { subjects }
}

impl SynthRegistry {
    pub fn find(&self, name: &str) -> Option<&SynthSubject> {
        self.subjects.iter().find(|s| s.name == name)
    }

    pub fn contexts(&self) -> Vec<String> {
        vec![".".into(), ".staging".into()]
    }

    pub fn snapshot(&self, context: Option<&str>) -> SubjectsSnapshot {
        let names: Vec<String> = self
            .subjects
            .iter()
            .filter(|s| match context {
                None => true,
                Some(".") => !s.name.starts_with(':'),
                Some(c) => s.name.starts_with(&format!(":{c}:")),
            })
            .map(|s| s.name.clone())
            .collect();
        SubjectsSnapshot {
            url: "http://schema-registry.local:8081".into(),
            subjects: names,
            compatibility: Some("BACKWARD".into()),
            mode: Some("READWRITE".into()),
            contexts: self.contexts(),
            elapsed: Duration::from_millis(80),
        }
    }

    pub fn info(&self, name: &str) -> Option<SubjectInfo> {
        self.find(name).map(|s| SubjectInfo {
            format: s.format.into(),
            latest: s.latest,
            id: s.id,
            references: s.refs,
        })
    }

    pub fn detail(&self, name: &str, show_deleted: bool) -> Option<SubjectDetail> {
        let s = self.find(name)?;
        let own = s.idx % 5 == 0;
        let mut incoming = HashMap::<i32, Vec<i32>>::new();
        for parent in &self.subjects {
            for (target, pin) in imports(parent) {
                if target == name {
                    incoming.entry(pin).or_default().extend(
                        (1..=parent.latest)
                            .filter(|v| !parent.deleted_versions.contains(v))
                            .map(|v| parent.id - (parent.latest - v)),
                    );
                }
            }
        }
        let mut versions = Vec::new();
        for v in 1..=s.latest {
            let deleted = s.deleted_versions.contains(&v);
            if deleted && !show_deleted {
                continue;
            }
            versions.push(SchemaVersion {
                version: v,
                id: s.id - (s.latest - v),
                format: s.format.into(),
                schema: schema_text(s, v),
                references: imports(s)
                    .map(|(name, pin)| (name.into(), name.into(), pin))
                    .collect(),
                referenced_by: ReverseReferences::Loaded(Ok(incoming
                    .remove(&v)
                    .unwrap_or_default())),
                deleted,
                ..Default::default()
            });
        }
        Some(SubjectDetail {
            compatibility: Some(if own { "FULL_TRANSITIVE" } else { "BACKWARD" }.into()),
            compatibility_own: own,
            mode: Some("READWRITE".into()),
            version_count: versions.len(),
            extra_previous: Default::default(),
            versions,
            elapsed: Duration::from_millis(25),
        })
    }
}

const FIELDS: &[(&str, &str)] = &[
    ("order_id", "string"),
    ("customer_id", "string"),
    ("currency", "string"),
    ("total", "double"),
    ("created_at", "long"),
    ("status", "string"),
    ("gift", "boolean"),
    ("coupon", "string"),
    ("channel", "string"),
    ("tax", "double"),
    ("region", "string"),
    ("risk_score", "int"),
];

pub fn schema_text(s: &SynthSubject, version: i32) -> String {
    let base = s
        .name
        .trim_start_matches(|c| c != ':' || false)
        .trim_start_matches(':');
    let _ = base;
    let record = s
        .name
        .rsplit(':')
        .next()
        .unwrap_or(&s.name)
        .split(['.', '-'])
        .filter(|p| !p.is_empty() && !p.chars().all(|c| c.is_ascii_digit()))
        .map(|p| {
            let mut c = p.chars();
            c.next()
                .map(|f| f.to_uppercase().collect::<String>() + c.as_str())
                .unwrap_or_default()
        })
        .collect::<String>();
    let record = if record.is_empty() {
        "Record".into()
    } else {
        record
    };
    let n = (3 + version as usize).min(FIELDS.len());
    match s.format {
        "avro" => {
            let fields: Vec<Value> = FIELDS[..n]
                .iter()
                .enumerate()
                .map(|(i, (name, ty))| {
                    if i >= 4 {
                        json!({"name": name, "type": ["null", ty], "default": null})
                    } else {
                        json!({"name": name, "type": ty})
                    }
                })
                .collect();
            serde_json::to_string_pretty(&json!({
                "type": "record",
                "name": record,
                "namespace": "com.example.events",
                "doc": format!("Version {version} of {}", s.name),
                "fields": fields
            }))
            .unwrap_or_default()
        }
        "protobuf" => {
            let mut out = String::from("syntax = \"proto3\";\n\npackage com.example.events;\n\n");
            for (name, _) in imports(s) {
                out.push_str(&format!("import \"{name}\";\n"));
            }
            if s.refs > 0 {
                out.push('\n');
            }
            out.push_str(&format!("// Version {version}\nmessage {record} {{\n"));
            for (i, (name, ty)) in FIELDS[..n].iter().enumerate() {
                let pt = match *ty {
                    "long" => "int64",
                    "int" => "int32",
                    "boolean" => "bool",
                    t => t,
                };
                out.push_str(&format!("  {pt} {name} = {};\n", i + 1));
            }
            out.push_str("}\n");
            out
        }
        _ => {
            let props: serde_json::Map<String, Value> = FIELDS[..n]
                .iter()
                .map(|(name, ty)| {
                    let t = match *ty {
                        "long" | "int" => "integer",
                        "double" => "number",
                        "boolean" => "boolean",
                        _ => "string",
                    };
                    (name.to_string(), json!({ "type": t }))
                })
                .collect();
            serde_json::to_string_pretty(&json!({
                "$schema": "http://json-schema.org/draft-07/schema#",
                "title": record,
                "type": "object",
                "properties": props,
                "required": ["order_id", "customer_id"],
                "additionalProperties": false
            }))
            .unwrap_or_default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups_scale_and_are_unique() {
        let g = build_groups(5_000);
        assert_eq!(g.groups.len(), 5_000);
        let names: HashSet<_> = g.groups.iter().map(|g| &g.name).collect();
        assert_eq!(names.len(), 5_000);
        let rows = group_rows(&g, 12.0, &HashSet::new());
        assert!(rows.rows.iter().any(|r| r.state == "Empty"));
    }

    #[test]
    fn huge_group_has_thousands_of_partitions() {
        let g = build_groups(100);
        let d = group_detail(&g, "huge-reprocessor", 5.0, &Overrides::new()).unwrap();
        assert_eq!(d.offsets.len(), 4000);
        assert_eq!(
            d.members
                .iter()
                .map(MemberRow::assigned_count)
                .sum::<usize>(),
            4000
        );
    }

    #[test]
    fn empty_group_lag_grows() {
        let g = build_groups(100);
        let a = group_detail(&g, "audit-archiver", 10.0, &Overrides::new()).unwrap();
        let b = group_detail(&g, "audit-archiver", 500.0, &Overrides::new()).unwrap();
        assert!(a.is_empty());
        assert!(b.total_lag() > a.total_lag());
    }

    #[test]
    fn sample_references_open_the_pinned_writer() {
        for size in [3, 6, 10, 128] {
            let reg = build_registry(size);
            assert_eq!(reg.subjects.len(), size);
            let mut ids = HashSet::new();
            let mut incoming = HashMap::<(String, i32), Vec<i32>>::new();
            let mut generated_edge = false;
            for s in &reg.subjects {
                let detail = reg.detail(&s.name, true).unwrap();
                assert_eq!(detail.versions.len(), s.latest as usize);
                for writer in &detail.versions {
                    assert!(ids.insert(writer.id), "duplicate writer ID {}", writer.id);
                    assert_eq!(writer.references.len(), s.refs);
                    for (file, subject, pin) in &writer.references {
                        let dep = reg.detail(subject, false).unwrap();
                        assert!(dep.versions.iter().any(|v| {
                            v.version == *pin && v.format == writer.format && !v.deleted
                        }));
                        if writer.format == "protobuf" {
                            assert!(writer.schema.contains(&format!("import \"{file}\";")));
                        }
                        if !writer.deleted {
                            generated_edge |= s.id >= 1000;
                            incoming
                                .entry((subject.clone(), *pin))
                                .or_default()
                                .push(writer.id);
                        }
                    }
                }
            }
            if size == 10 {
                assert_eq!(incoming[&("money.avsc".into(), 5)], [101, 102, 103]);
                // payments.settled-value v2 (ID 209) is soft-deleted.
                assert_eq!(incoming[&("customer.proto".into(), 2)], [208, 210, 211]);
            }
            if size == 128 {
                assert!(generated_edge, "expected generated imports");
            }
            for s in &reg.subjects {
                for writer in reg.detail(&s.name, true).unwrap().versions {
                    let key = (s.name.clone(), writer.version);
                    let mut expected = incoming.remove(&key).unwrap_or_default();
                    let ReverseReferences::Loaded(Ok(mut actual)) = writer.referenced_by else {
                        panic!("missing incoming references for {key:?}");
                    };
                    expected.sort_unstable();
                    actual.sort_unstable();
                    assert_eq!(actual, expected, "wrong incoming IDs for {key:?}");
                }
            }
            assert!(incoming.is_empty());
        }
    }

    #[test]
    fn registry_scales_and_versions_differ() {
        let r = build_registry(5_000);
        assert_eq!(r.subjects.len(), 5_000);
        let d = r.detail("orders-value", false).unwrap();
        assert_eq!(d.versions.len(), 3);
        assert_ne!(d.versions[0].schema, d.versions[2].schema);
        serde_json::from_str::<Value>(&d.versions[0].schema).unwrap();
        let p = r.detail("payments.settled-value", true).unwrap();
        assert!(p.versions.iter().any(|v| v.deleted));
        assert!(
            r.detail("payments.settled-value", false)
                .unwrap()
                .versions
                .iter()
                .all(|v| !v.deleted)
        );
    }
}
