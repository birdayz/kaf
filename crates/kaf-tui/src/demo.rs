//! Demo data for `kaf ui --demo`: a believable, deterministic cluster so the
//! views that kaf-client cannot feed yet (topic detail, groups, messages) can
//! be reviewed. Everything is a pure function of the time `t` (seconds), so
//! snapshot tests are stable; only the message cursor is stateful.

use std::collections::HashMap;
use std::f64::consts::TAU;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use kaf_core::browse::{History, Rates};
use kaf_core::record::decode::{JsonDecoder, SchemaInfo, ValueDecoder};
use kaf_core::record::format::DecodedRecord;
use kaf_core::record::{Bytes, Header, Record, TimestampType};

use crate::model::{
    ClusterRow, ConfigRow, ConnState, ConsumerRow, Failure, GroupDetail, GroupOffsetRow, GroupRow,
    GroupState, MemberRow, NodeRow, NodesView, PartitionRow, Reach, SchemaVersion, SchemasView,
    SubjectDetail, TopicDetail, TopicRow,
};
use crate::mutate::{PlanRow, PlanView, ResetSpec};
use crate::source::Update;

/// Demo time at start: an hour in, so offsets look established.
pub const T0: f64 = 3600.0;
/// Wall clock of demo time 0 (2026-12-08T08:00:00Z), for record timestamps.
const EPOCH_MS: i64 = 1_796_716_800_000;
const BROKERS: i32 = 6;
const CURRENT: &str = "prod-eu";

pub struct Demo {
    start: Instant,
    cursors: Mutex<HashMap<String, u64>>,
    /// Partitions the message stream is restricted to (`P`), by topic.
    partitions: Mutex<HashMap<String, Vec<i32>>>,
}

impl Default for Demo {
    fn default() -> Self {
        Self::new()
    }
}

struct TopicSpec {
    name: &'static str,
    partitions: i32,
    rf: i32,
    internal: bool,
    /// Mean records/s.
    rate: f64,
    /// Average record size in bytes.
    avg_bytes: u64,
    compact: bool,
}

const fn topic(name: &'static str, partitions: i32, rate: f64, avg_bytes: u64) -> TopicSpec {
    TopicSpec {
        name,
        partitions,
        rf: 3,
        internal: false,
        rate,
        avg_bytes,
        compact: false,
    }
}

const TOPICS: &[TopicSpec] = &[
    topic("audit.log", 24, 9100.0, 610),
    topic("cdc.public.accounts", 6, 42.0, 1400),
    topic("cdc.public.transactions", 12, 980.0, 1650),
    topic("clickstream", 48, 22000.0, 420),
    TopicSpec {
        compact: true,
        ..topic("connect-configs", 1, 0.0, 900)
    },
    TopicSpec {
        compact: true,
        ..topic("connect-offsets", 25, 0.2, 180)
    },
    TopicSpec {
        compact: true,
        ..topic("customers", 6, 4.0, 2100)
    },
    topic("email.outbox", 3, 35.0, 3800),
    topic("fraud.alerts", 3, 2.5, 760),
    topic("inventory.updates", 12, 310.0, 520),
    topic("ledger.entries", 12, 260.0, 880),
    TopicSpec {
        rf: 2,
        ..topic("metrics.raw", 32, 15000.0, 240)
    },
    topic("notifications", 6, 210.0, 640),
    topic("orders", 12, 840.0, 1150),
    topic("orders.retry", 3, 0.4, 1150),
    topic("payments", 6, 120.0, 930),
    topic("payments.dlq", 3, 0.0, 1300),
    topic("pricing.changes", 6, 18.0, 300),
    topic("recommendations.v2", 6, 130.0, 2600),
    topic("search.index", 12, 1450.0, 3100),
    topic("sessions", 24, 5600.0, 350),
    topic("shipments", 6, 75.0, 1020),
    TopicSpec {
        compact: true,
        ..topic("_schemas", 1, 0.0, 1800)
    },
    TopicSpec {
        internal: true,
        compact: true,
        ..topic("__consumer_offsets", 50, 400.0, 120)
    },
    TopicSpec {
        internal: true,
        compact: true,
        ..topic("__transaction_state", 50, 3.0, 150)
    },
];

struct SubjectSpec {
    name: &'static str,
    format: &'static str,
    compat: &'static str,
    first_id: i32,
    versions: &'static [&'static str],
}

const ORDERS_V1: &str = r#"{"type":"record","name":"Order","namespace":"com.acme.orders","fields":[{"name":"order_id","type":"string"},{"name":"customer_id","type":"string"},{"name":"amount","type":"double"},{"name":"currency","type":"string"}]}"#;
const ORDERS_V2: &str = r#"{"type":"record","name":"Order","namespace":"com.acme.orders","fields":[{"name":"order_id","type":"string"},{"name":"customer_id","type":"string"},{"name":"amount","type":"double"},{"name":"currency","type":"string"},{"name":"items","type":{"type":"array","items":{"type":"record","name":"Item","fields":[{"name":"sku","type":"string"},{"name":"qty","type":"int"}]}}}]}"#;
const ORDERS_V3: &str = r#"{"type":"record","name":"Order","namespace":"com.acme.orders","fields":[{"name":"order_id","type":"string"},{"name":"customer_id","type":"string"},{"name":"amount","type":"double"},{"name":"currency","type":"string","default":"EUR"},{"name":"items","type":{"type":"array","items":{"type":"record","name":"Item","fields":[{"name":"sku","type":"string"},{"name":"qty","type":"int"}]}}},{"name":"express","type":"boolean","default":false},{"name":"coupon","type":["null","string"],"default":null}]}"#;
const PAYMENT_V1: &str = "syntax = \"proto3\";\npackage com.acme.payments;\n\nmessage Payment {\n  string payment_id = 1;\n  string order_id = 2;\n  double amount = 3;\n  string method = 4;\n}\n";
const PAYMENT_V2: &str = "syntax = \"proto3\";\npackage com.acme.payments;\n\nimport \"google/protobuf/timestamp.proto\";\n\nmessage Payment {\n  string payment_id = 1;\n  string order_id = 2;\n  double amount = 3;\n  string method = 4;\n  Status status = 5;\n  google.protobuf.Timestamp captured_at = 6;\n\n  enum Status {\n    UNKNOWN = 0;\n    AUTHORIZED = 1;\n    CAPTURED = 2;\n    DECLINED = 3;\n  }\n}\n";
const CUSTOMER_V1: &str = r##"{"$schema":"http://json-schema.org/draft-07/schema#","title":"Customer","type":"object","required":["id","email"],"properties":{"id":{"type":"string"},"email":{"type":"string","format":"email"},"tier":{"type":"string","enum":["free","pro"]}}}"##;
const STRING_KEY: &str = r#""string""#;
const EVENT_V1: &str = r#"{"type":"record","name":"Event","namespace":"com.acme.web","fields":[{"name":"id","type":"long"},{"name":"type","type":"string"},{"name":"customer_id","type":"string"}]}"#;

const SUBJECTS: &[SubjectSpec] = &[
    SubjectSpec {
        name: "clickstream-value",
        format: "avro",
        compat: "BACKWARD",
        first_id: 101,
        versions: &[EVENT_V1],
    },
    SubjectSpec {
        name: "customers-value",
        format: "json",
        compat: "FULL",
        first_id: 61,
        versions: &[CUSTOMER_V1],
    },
    SubjectSpec {
        name: "orders-key",
        format: "avro",
        compat: "BACKWARD",
        first_id: 12,
        versions: &[STRING_KEY],
    },
    SubjectSpec {
        name: "orders-value",
        format: "avro",
        compat: "BACKWARD",
        first_id: 28, // v3 is the writer with ID 42 in demo records.
        versions: &[ORDERS_V1, ORDERS_V2, ORDERS_V3],
    },
    SubjectSpec {
        name: "payments-value",
        format: "protobuf",
        compat: "FORWARD_TRANSITIVE",
        first_id: 77,
        versions: &[PAYMENT_V1, PAYMENT_V2],
    },
];

/// Topic whose ISR is shrunk on some partitions.
const UNDER_REPLICATED: (&str, [i32; 2]) = ("inventory.updates", [3, 7]);

struct GroupSpec {
    name: &'static str,
    state: GroupState,
    kind: &'static str,
    members: u32,
    topics: &'static [&'static str],
    lag: fn(f64) -> Option<i64>,
}

fn wave(t: f64, period: f64, phase: f64) -> f64 {
    (TAU * t / period + phase).sin()
}

fn groups() -> Vec<GroupSpec> {
    use GroupState::*;
    vec![
        GroupSpec {
            name: "analytics",
            state: Empty,
            kind: "consumer",
            members: 0,
            topics: &["clickstream", "sessions"],
            // Stopped: lag grows with the topics' throughput.
            lag: |t| Some(1_204_332 + (t * 27.6) as i64),
        },
        GroupSpec {
            name: "billing",
            state: Stable,
            kind: "consumer",
            members: 3,
            topics: &["orders", "payments"],
            lag: |t| Some((14.0 + 11.0 * wave(t, 23.0, 0.3)).max(0.0) as i64),
        },
        GroupSpec {
            name: "connect-s3-sink",
            state: Stable,
            kind: "connect",
            members: 3,
            topics: &["audit.log"],
            lag: |t| Some((2100.0 + 1900.0 * wave(t, 31.0, 1.1)) as i64),
        },
        GroupSpec {
            name: "email-sender",
            state: Stable,
            kind: "classic",
            members: 2,
            topics: &["email.outbox", "notifications"],
            lag: |t| Some((4.0 + 4.0 * wave(t, 11.0, 0.0)) as i64),
        },
        GroupSpec {
            name: "fraud-detector",
            state: Stable,
            kind: "consumer",
            members: 4,
            topics: &["fraud.alerts", "orders", "payments"],
            lag: |t| Some((40.0 + 38.0 * wave(t, 17.0, 2.0)) as i64),
        },
        GroupSpec {
            name: "inventory-sync",
            state: CompletingRebalance,
            kind: "consumer",
            members: 3,
            topics: &["inventory.updates"],
            lag: |t| Some((880.0 + 300.0 * wave(t, 9.0, 0.5)) as i64),
        },
        GroupSpec {
            name: "ledger-writer",
            state: Stable,
            kind: "consumer",
            members: 2,
            topics: &["ledger.entries", "payments"],
            lag: |_| Some(0),
        },
        GroupSpec {
            name: "legacy-reporting",
            state: Dead,
            kind: "classic",
            members: 0,
            topics: &[],
            lag: |_| None,
        },
        GroupSpec {
            name: "recommendations-trainer",
            state: Empty,
            kind: "consumer",
            members: 0,
            topics: &["recommendations.v2"],
            lag: |_| Some(9_120),
        },
        GroupSpec {
            name: "search-indexer",
            state: PreparingRebalance,
            kind: "consumer",
            members: 6,
            topics: &["search.index"],
            lag: |t| Some((4200.0 + 3900.0 * wave(t, 37.0, 4.0)) as i64),
        },
    ]
}

impl Demo {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            cursors: Mutex::new(HashMap::new()),
            partitions: Mutex::new(HashMap::new()),
        }
    }

    /// Current demo time in seconds.
    pub fn now(&self) -> f64 {
        T0 + self.start.elapsed().as_secs_f64()
    }

    pub fn clusters() -> Vec<ClusterRow> {
        let c = |name: &str, broker: &str, provider: &str, auth: &str| ClusterRow {
            name: name.into(),
            brokers: vec![broker.into()],
            provider: Some(provider.into()),
            auth: auth.into(),
            ..ClusterRow::default()
        };
        vec![
            ClusterRow {
                color: Some("red".into()),
                read_only: true,
                brokers: vec![
                    "pkc-4r087.eu-central-1.aws.confluent.cloud:9092".into(),
                    "pkc-4r087-2.eu-central-1.aws.confluent.cloud:9092".into(),
                ],
                ..c(CURRENT, "", "confluent", "SASL_SSL · PLAIN")
            },
            c(
                "staging",
                "seed-2c41a8f0.cu8bbm4l1r.fmc.prd.cloud.redpanda.com:9092",
                "redpanda",
                "SASL_SSL · SCRAM-SHA-256",
            ),
            c(
                "msk-analytics",
                "b-1.analytics.x7k2pq.c3.kafka.eu-west-1.amazonaws.com:9098",
                "msk",
                "SASL_SSL · AWS_MSK_IAM",
            ),
            ClusterRow {
                via: Some("k8s://kind-dev/kafka".into()),
                source: Some(crate::model::SourceRow {
                    provider: "kind-dev".into(),
                    id: "kafka/my-cluster".into(),
                    kind: "strimzi".into(),
                }),
                ..c(
                    "k8s-dev",
                    "my-cluster-kafka-bootstrap.kafka:9092",
                    "strimzi",
                    "PLAINTEXT",
                )
            },
            c("local", "localhost:9092", "local", "PLAINTEXT"),
        ]
    }

    pub fn current_cluster() -> &'static str {
        CURRENT
    }

    /// The answers of a manager with demo providers: a reachable implicit
    /// kube context, a configured context that forbids listing, and one
    /// suggestion. Changes are refused: the demo has no config file.
    pub fn manage(job: &crate::manage::Job) -> Vec<crate::manage::Event> {
        use crate::manage::{Event, Found, Op};
        let Op::Discover { only } = &job.op else {
            return vec![Event::Done(
                job.id,
                Err(crate::manage::Failure::error(
                    "kaf ui --demo doesn't change the config",
                    vec!["Run kaf ui without --demo to manage your clusters.".into()],
                )),
            )];
        };
        let mut out = vec![
            Event::Providers(Self::providers()),
            Event::Suggestions(Self::suggestions(), Vec::new()),
        ];
        for (name, result) in [
            ("prod-k8s", Err(Self::forbidden())),
            (
                "kind-dev",
                Ok(Found {
                    clusters: Self::discovered(),
                    warnings: Vec::new(),
                }),
            ),
        ] {
            if only.as_deref().is_none_or(|o| o == name) {
                out.push(Event::Discovering(name.into()));
                out.push(Event::Discovered(name.into(), result));
            }
        }
        out
    }

    pub fn providers() -> Vec<crate::model::ProviderRow> {
        use kaf_core::provider::{Caps, Login};
        let row = |name: &str, implicit: bool, identity: &str, settings: &str| {
            crate::model::ProviderRow {
                name: name.into(),
                type_id: "k8s".into(),
                implicit,
                identity: identity.into(),
                login: Some(Login::Delegated),
                expires: None,
                caps: Caps::LOGIN | Caps::DISCOVER | Caps::REFRESH | Caps::ROUTE,
                settings: serde_yaml_ng::from_str(settings).unwrap_or_default(),
            }
        };
        vec![
            row(
                "prod-k8s",
                false,
                "context prod-eu-k8s, namespaces kafka",
                "{context: prod-eu-k8s, namespaces: [kafka]}",
            ),
            row("kind-dev", true, "context kind-dev, all namespaces", "{}"),
        ]
    }

    pub fn suggestions() -> Vec<kaf_core::provider::suggest::Suggestion> {
        vec![kaf_core::provider::suggest::Suggestion {
            type_id: "k8s".into(),
            name: "staging-eks".into(),
            label: "staging-eks".into(),
            origin: "kubeconfig",
            current: false,
            settings: serde_yaml_ng::from_str("{context: staging-eks}").unwrap_or_default(),
        }]
    }

    pub fn forbidden() -> crate::manage::Failure {
        crate::manage::Failure::error(
            "provider \"prod-k8s\": kafkas.kafka.strimzi.io is forbidden: User \"dev\" cannot list resource \"kafkas\" in namespace \"kafka\"",
            vec!["Your kube user may not list these resources; limit the namespaces (P, then e) or ask for read access in prod-eu-k8s.".into()],
        )
    }

    pub fn discovered() -> Vec<kaf_core::provider::Discovered> {
        let d = |id: &str, kind: &str, state: &str, auth: &str, bootstrap: &str| {
            kaf_core::provider::Discovered {
                provider: "kind-dev".into(),
                id: id.into(),
                path: id.into(),
                kind: kind.into(),
                state: state.into(),
                network: "cluster".into(),
                auth: auth.into(),
                bootstrap: bootstrap.into(),
                name: format!("k8s/{id}"),
                detail: std::sync::Arc::new(()),
            }
        };
        vec![
            d(
                "kafka/my-cluster",
                "strimzi",
                "ready",
                "scram",
                "my-cluster-kafka-bootstrap.kafka.svc:9094",
            ),
            d(
                "redpanda/rp",
                "redpanda",
                "ready",
                "scram",
                "rp.redpanda.svc.cluster.local:9093",
            ),
            d(
                "analytics/events",
                "strimzi",
                "not-ready",
                "mtls",
                "events-kafka-bootstrap.analytics.svc:9093",
            ),
            d(
                "default/kafka",
                "service",
                "unknown",
                "-",
                "kafka.default.svc:9092",
            ),
        ]
    }

    pub fn reach(cluster: &str) -> Reach {
        match cluster {
            "prod-eu" => Reach::Reachable(Duration::from_millis(18)),
            "staging" => Reach::Reachable(Duration::from_millis(42)),
            "msk-analytics" => Reach::Unreachable("timed out".into()),
            "k8s-dev" => Reach::Tunneled,
            _ => Reach::Reachable(Duration::from_micros(400)),
        }
    }

    pub fn topics_at(&self, t: f64) -> Vec<TopicRow> {
        TOPICS
            .iter()
            .map(|s| {
                let (low, high) = watermarks(s, t);
                let records = high - low;
                TopicRow {
                    name: s.name.into(),
                    partitions: s.partitions,
                    replication_factor: s.rf,
                    uneven_replication: false,
                    internal: s.internal,
                    records: Some(records),
                    size_bytes: Some(records * s.avg_bytes),
                    high_watermark_sum: Some(high),
                    rate: None,
                    rate_history: Vec::new(),
                    under_replicated: Some(if s.name == UNDER_REPLICATED.0 { 2 } else { 0 }),
                }
            })
            .collect()
    }

    pub fn nodes_at(&self, _t: f64) -> NodesView {
        let mut leaders = [0u32; BROKERS as usize];
        let mut replicas = [0u32; BROKERS as usize];
        for s in TOPICS {
            for p in 0..s.partitions {
                let r = replica_set(s, p);
                leaders[(r[0] - 1) as usize] += 1;
                for b in r {
                    replicas[(b - 1) as usize] += 1;
                }
            }
        }
        NodesView {
            cluster_id: "lkc-9x2m7q".into(),
            controller_id: 2,
            nodes: (1..=BROKERS)
                .map(|id| NodeRow {
                    id,
                    host: format!("b{id}-pkc-4r087.eu-central-1.aws.confluent.cloud"),
                    port: 9092,
                    rack: Some(format!("euc1-az{}", (id - 1) % 3 + 1)),
                    is_controller: id == 2,
                    is_fenced: false,
                    leaders: Some(leaders[(id - 1) as usize]),
                    replicas: Some(replicas[(id - 1) as usize]),
                })
                .collect(),
        }
    }

    pub fn groups_at(&self, t: f64) -> Vec<GroupRow> {
        groups()
            .into_iter()
            .map(|g| GroupRow {
                name: g.name.into(),
                state: g.state,
                kind: g.kind.into(),
                members: g.members,
                topics: g.topics.len() as u32,
                lag: (g.lag)(t),
                lag_history: Vec::new(),
            })
            .collect()
    }

    pub fn topic_at(&self, name: &str, t: f64) -> Result<TopicDetail, Failure> {
        let s = spec(name)?;
        let partitions = (0..s.partitions)
            .map(|p| {
                let w = weight(s, p);
                let (low, high) = watermarks(s, t);
                let replicas = replica_set(s, p);
                let mut isr = replicas.clone();
                if s.name == UNDER_REPLICATED.0 && UNDER_REPLICATED.1.contains(&p) {
                    isr.pop();
                }
                let (lo, hi) = ((low as f64 * w) as i64, (high as f64 * w) as i64);
                PartitionRow {
                    id: p,
                    leader: replicas.first().copied(),
                    replicas,
                    isr,
                    low: lo,
                    high: hi,
                    size_bytes: Some((hi - lo).max(0) as u64 * s.avg_bytes),
                }
            })
            .collect();
        let consumers = groups()
            .into_iter()
            .filter(|g| g.topics.contains(&s.name))
            .map(|g| ConsumerRow {
                group: g.name.into(),
                state: g.state,
                members: g.members,
                lag: (g.lag)(t).unwrap_or(0) / g.topics.len().max(1) as i64,
            })
            .collect();
        Ok(TopicDetail {
            name: s.name.into(),
            partitions,
            configs: configs(s),
            consumers,
        })
    }

    pub fn group_at(&self, name: &str, t: f64) -> Result<GroupDetail, Failure> {
        let g = groups()
            .into_iter()
            .find(|g| g.name == name)
            .ok_or_else(|| not_found("consumer group", name))?;
        let total = (g.lag)(t);
        let members: Vec<MemberRow> = (0..g.members)
            .map(|m| {
                let client_id = format!("{}-{:04x}-{m}", g.name, hash(g.name) & 0xffff);
                MemberRow {
                    member_id: format!("{client_id}-{:08x}", hash(&client_id)),
                    client_id,
                    host: format!("/10.0.{}.{}", 3 + m, 14 + m * 7),
                    assignment: Vec::new(),
                }
            })
            .collect();
        let mut members = members;
        let parts: Vec<(&TopicSpec, i32)> = g
            .topics
            .iter()
            .filter_map(|n| TOPICS.iter().find(|s| s.name == *n))
            .flat_map(|s| (0..s.partitions).map(move |p| (s, p)))
            .collect();
        let weight_sum: f64 = parts.iter().map(|(s, p)| weight(s, *p)).sum();
        let mut offsets = Vec::with_capacity(parts.len());
        for (i, (s, p)) in parts.iter().enumerate() {
            let (low, high) = watermarks(s, t);
            let w = weight(s, *p);
            let (log_start, end) = ((low as f64 * w) as i64, (high as f64 * w) as i64);
            let member = (!members.is_empty()).then(|| i % members.len());
            if let Some(m) = member {
                let a = &mut members[m].assignment;
                match a.iter_mut().find(|(n, _)| n == s.name) {
                    Some((_, ps)) => ps.push(*p),
                    None => a.push((s.name.into(), vec![*p])),
                }
            }
            // One partition of the stopped analytics group never committed.
            let uncommitted = g.name == "analytics" && s.name == "sessions" && *p == 0;
            let lag = total.map(|l| (l as f64 * weight(s, *p) / weight_sum).round() as i64);
            let (committed, lag) = if uncommitted {
                (None, lag)
            } else {
                (lag.map(|l| (end - l).max(log_start)), lag)
            };
            // Retention removed most of the never-committed partition, so its
            // lag (from the log start, audit G5) stays plausible.
            let log_start = if uncommitted {
                end - lag.unwrap_or(0)
            } else {
                log_start
            };
            offsets.push(GroupOffsetRow {
                topic: s.name.into(),
                partition: *p,
                committed,
                log_start,
                end,
                lag,
                member: member.map(|m| members[m].client_id.clone()),
            });
        }
        Ok(GroupDetail {
            name: g.name.into(),
            state: g.state,
            kind: g.kind.into(),
            assignor: (g.members > 0).then(|| {
                if g.kind == "consumer" {
                    "uniform"
                } else {
                    "range"
                }
                .to_string()
            }),
            coordinator: Some((hash(g.name) % BROKERS as u64) as i32 + 1),
            members,
            offsets,
            lag_history: Vec::new(),
        })
    }

    /// Records produced since the previous call for `topic` (the last 150 on
    /// the first call), as a live tail would deliver them.
    pub fn records_until(&self, topic: &str, t: f64) -> Result<Vec<DecodedRecord>, Failure> {
        let s = spec(topic)?;
        let per_sec = if s.rate <= 0.0 {
            0.0
        } else {
            s.rate.clamp(0.5, 6.0)
        };
        let total = (t * per_sec) as u64 + 150;
        let mut cursors = self
            .cursors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let from = cursors.get(topic).copied().unwrap_or(total - 150);
        cursors.insert(topic.to_string(), total);
        let rate = per_sec.max(0.5);
        let only = self
            .partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(topic)
            .cloned();
        Ok((from..total.min(from + 500))
            .map(|n| record(s, n, rate))
            .filter(|r| {
                only.as_ref()
                    .is_none_or(|p| p.contains(&r.record.partition))
            })
            .collect())
    }

    pub fn schemas(&self) -> SchemasView {
        let mut subjects: Vec<String> = SUBJECTS.iter().map(|s| s.name.to_string()).collect();
        subjects.sort();
        SchemasView {
            context: ".".into(),
            contexts: vec![".".into()],
            url: "https://psrc-4r087.eu-central-1.aws.confluent.cloud".into(),
            subjects,
            compatibility: Some("BACKWARD".into()),
            mode: Some("READWRITE".into()),
        }
    }

    pub fn subject(&self, name: &str) -> Result<SubjectDetail, Failure> {
        let s = SUBJECTS
            .iter()
            .find(|s| s.name == name)
            .ok_or_else(|| not_found("subject", name))?;
        Ok(SubjectDetail {
            name: s.name.into(),
            latest: Some(s.versions.len() as i32),
            compatibility: Some(s.compat.into()),
            mode: Some("READWRITE".into()),
            versions: s
                .versions
                .iter()
                .enumerate()
                .map(|(i, text)| SchemaVersion {
                    version: i as i32 + 1,
                    id: s.first_id + i as i32 * 7,
                    format: s.format.into(),
                    schema: (*text).into(),
                    metadata: (s.name == "orders-value" && i == 2).then(|| {
                        serde_json::json!({
                            "properties": { "owner": "checkout" },
                            "tags": { "**.customer_id": ["PII"] }
                        })
                    }),
                    ..Default::default()
                })
                .collect(),
        })
    }

    /// The offset reset preview for `spec`, from the demo group's offsets.
    pub fn plan_reset(&self, spec: &ResetSpec) -> Result<PlanView, Failure> {
        self.plan_reset_at(spec, self.now())
    }

    /// Use the same demo time as the group detail in reproducible screens.
    pub(crate) fn plan_reset_at(&self, spec: &ResetSpec, t: f64) -> Result<PlanView, Failure> {
        let g = self.group_at(&spec.group, t)?;
        if !g.members.is_empty() {
            return Err(Failure::error(
                format!("group {} has {} active members", g.name, g.members.len()),
                vec!["Stop the group's consumers first: offsets can only be reset while the group is empty.".into()],
            ));
        }
        let to = spec.to.trim().to_ascii_lowercase();
        let rows = spec
            .partitions
            .iter()
            .filter_map(|(t, p)| {
                let o = g
                    .offsets
                    .iter()
                    .find(|o| &o.topic == t && o.partition == *p)?;
                let (new, clamped) = match to.as_str() {
                    "earliest" | "oldest" => (o.log_start, false),
                    "latest" | "newest" => (o.end, false),
                    n => match n.parse::<i64>() {
                        Ok(v) => (v.clamp(o.log_start, o.end), v < o.log_start || v > o.end),
                        // Timestamps: pretend a tenth of the log is older.
                        Err(_) => (o.log_start + (o.end - o.log_start) / 10, false),
                    },
                };
                Some(PlanRow {
                    topic: t.clone(),
                    partition: *p,
                    current: o.committed,
                    new,
                    delta: o.committed.map(|c| new - c),
                    log_start: o.log_start,
                    end: o.end,
                    clamped,
                })
            })
            .collect();
        Ok(PlanView {
            group: spec.group.clone(),
            to: spec.to.clone(),
            state: Some(g.state.label().to_string()),
            rows,
        })
    }

    /// Restricts the demo tail to `partitions` (`None`: all).
    pub fn set_partitions(&self, topic: &str, partitions: Option<Vec<i32>>) {
        let mut m = self
            .partitions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match partitions {
            Some(p) => m.insert(topic.to_string(), p),
            None => m.remove(topic),
        };
    }

    /// Restarts the demo tail (seek).
    pub fn reset_cursor(&self, topic: &str) {
        self.cursors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(topic);
    }

    /// Everything the list views need at demo time `t`, as a session delivers
    /// it after a minute of polling (rates and lag histories included).
    /// Deterministic: for tests, screenshots and the session's warm-up.
    pub fn updates_at(&self, t: f64) -> Vec<Update> {
        let base = Instant::now();
        let mut rates = Rates::new(60);
        let mut lag: HashMap<String, History> = HashMap::new();
        let mut topics = Vec::new();
        let mut groups = Vec::new();
        for back in (0..=40u32).rev() {
            let at = t - f64::from(back);
            let when = base + Duration::from_secs(u64::from(40 - back));
            topics = self.topics_at(at);
            for row in &mut topics {
                if let Some(h) = row.high_watermark_sum {
                    rates.observe(&row.name, when, h);
                    row.rate = rates.rate(&row.name);
                    row.rate_history = rates.history(&row.name);
                }
            }
            groups = self.groups_at(at);
            for g in &mut groups {
                if let Some(l) = g.lag {
                    let h = lag
                        .entry(g.name.clone())
                        .or_insert_with(|| History::new(60));
                    h.push(l as f64);
                    g.lag_history = h.to_vec();
                }
            }
        }
        let mut out = vec![
            Update::Conn(ConnState::Connected {
                brokers: BROKERS as usize,
            }),
            Update::Topics(Ok(topics)),
            Update::Nodes(Ok(self.nodes_at(t))),
            Update::Groups(Ok(groups)),
        ];
        for c in Self::clusters() {
            out.push(Update::Probe(c.name.clone(), Self::reach(&c.name)));
        }
        out
    }

    /// Group detail at `t` with the lag history a session would have.
    pub fn group_with_history(&self, name: &str, t: f64) -> Result<GroupDetail, Failure> {
        let mut g = self.group_at(name, t)?;
        let spec = groups().into_iter().find(|s| s.name == name);
        if let Some(s) = spec {
            g.lag_history = (0..=59u32)
                .rev()
                .filter_map(|back| (s.lag)(t - f64::from(back)).map(|l| l as f64))
                .collect();
        }
        Ok(g)
    }

    /// The first `n` records of the live tail at time `t`, without moving
    /// the cursor (for tests).
    pub fn records_at(topic: &str, t: f64, n: u64) -> Vec<DecodedRecord> {
        let Ok(s) = spec(topic) else {
            return Vec::new();
        };
        let per_sec = s.rate.clamp(0.5, 6.0);
        let total = (t * per_sec) as u64 + 150;
        (total.saturating_sub(n)..total)
            .map(|i| record(s, i, per_sec))
            .collect()
    }
}

fn spec(name: &str) -> Result<&'static TopicSpec, Failure> {
    TOPICS
        .iter()
        .find(|s| s.name == name)
        .ok_or_else(|| not_found("topic", name))
}

fn not_found(what: &str, name: &str) -> Failure {
    Failure::error(
        format!("{what} {name} not found"),
        vec!["It may have been deleted; press esc to go back.".to_string()],
    )
}

/// Integral of the rate function from 0 to t: a mean rate modulated by two
/// waves, so sparklines move like real traffic.
fn produced(s: &TopicSpec, t: f64) -> f64 {
    if s.rate <= 0.0 {
        return 0.0;
    }
    let period = 40.0 + (hash(s.name) % 50) as f64;
    let phase = (hash(s.name) % 628) as f64 / 100.0;
    let w = TAU / period;
    let (a1, a2, k) = (0.45, 0.15, 3.7);
    s.rate
        * (t - a1 / w * ((w * t + phase).cos() - phase.cos())
            - a2 / (k * w) * ((k * w * t + 2.0 * phase).cos() - (2.0 * phase).cos()))
}

/// Summed (low, high) watermarks at time t.
fn watermarks(s: &TopicSpec, t: f64) -> (u64, u64) {
    let retained = if s.rate > 0.0 {
        s.rate * 86_400.0 * 2.0
    } else {
        (hash(s.name) % 5000) as f64 + 12.0
    };
    let low = (retained * 0.35) as u64;
    let high = (retained + produced(s, t)) as u64;
    (low, high)
}

/// Partition share of a topic's records: mildly skewed, like keyed data.
fn weight(s: &TopicSpec, p: i32) -> f64 {
    let raw = |p: i32| 1.0 + 0.3 * (f64::from(p) * 1.7 + (hash(s.name) % 7) as f64).sin();
    let sum: f64 = (0..s.partitions).map(raw).sum();
    raw(p) / sum
}

fn replica_set(s: &TopicSpec, p: i32) -> Vec<i32> {
    let leader = ((hash(s.name) as i32 & 0x7fff) + p) % BROKERS + 1;
    (0..s.rf).map(|i| (leader - 1 + i) % BROKERS + 1).collect()
}

fn configs(s: &TopicSpec) -> Vec<ConfigRow> {
    let set = |name: &str, value: &str, source: &str| ConfigRow {
        name: name.into(),
        value: Some(value.into()),
        is_default: source == "default",
        sensitive: false,
        source: source.into(),
    };
    let topic_or_default = |name: &str, custom: Option<&str>, default: &str| match custom {
        Some(v) => set(name, v, "topic"),
        None => set(name, default, "default"),
    };
    let mut c = vec![
        topic_or_default("cleanup.policy", s.compact.then_some("compact"), "delete"),
        topic_or_default(
            "compression.type",
            matches!(s.name, "clickstream" | "metrics.raw" | "audit.log").then_some("zstd"),
            "producer",
        ),
        set("delete.retention.ms", "86400000", "default"),
        set("file.delete.delay.ms", "60000", "default"),
        set("flush.messages", "9223372036854775807", "default"),
        set("index.interval.bytes", "4096", "default"),
        topic_or_default(
            "max.message.bytes",
            (s.name == "search.index").then_some("8388608"),
            "1048588",
        ),
        set("message.timestamp.type", "CreateTime", "default"),
        set("min.compaction.lag.ms", "0", "default"),
        set("min.insync.replicas", "2", "broker"),
        topic_or_default(
            "retention.bytes",
            (s.name == "metrics.raw").then_some("107374182400"),
            "-1",
        ),
        topic_or_default(
            "retention.ms",
            match s.name {
                "orders" | "payments" | "ledger.entries" => Some("1209600000"),
                "clickstream" | "metrics.raw" => Some("259200000"),
                _ if s.compact => Some("-1"),
                _ => None,
            },
            "604800000",
        ),
        set("segment.bytes", "1073741824", "default"),
        set("segment.ms", "604800000", "default"),
        set("unclean.leader.election.enable", "false", "default"),
    ];
    c.sort_by(|a, b| a.name.cmp(&b.name));
    c
}

const CUSTOMERS: [&str; 8] = [
    "cus-0042", "cus-1187", "cus-0007", "cus-2210", "cus-0815", "cus-3141", "cus-1999", "cus-0404",
];

/// A demo record: real bytes, decoded like a live one (JSON) plus, on the
/// `orders` topic, the schema chip a registry-backed decode would add.
fn record(s: &TopicSpec, n: u64, per_sec: f64) -> DecodedRecord {
    let h = hash(&format!("{}{n}", s.name));
    let key = CUSTOMERS[(h % CUSTOMERS.len() as u64) as usize];
    let partition = (hash(key) % s.partitions.max(1) as u64) as i32;
    let ts = EPOCH_MS + (n as f64 / per_sec * 1000.0) as i64;
    let offset = 1_204_000 + (n / s.partitions.max(1) as u64) as i64;
    let amount = (h % 50_000) as f64 / 100.0;
    let value: Option<String> = match s.name {
        "orders" | "orders.retry" => Some(format!(
            r#"{{"order_id":"ord-{n}","customer_id":"{key}","amount":{amount},"currency":"EUR","items":[{{"sku":"sku-{}","qty":{}}}],"express":{},"coupon":null,"shipping":{{"method":"dhl","address":{{"city":"Berlin","zip":"10115"}}}}}}"#,
            h % 900 + 100,
            h % 3 + 1,
            h.is_multiple_of(4)
        )),
        "payments" | "payments.dlq" => Some(format!(
            r#"{{"payment_id":"pay-{n}","order_id":"ord-{}","amount":{amount},"method":"{}","status":"{}"}}"#,
            n.saturating_sub(3),
            ["card", "sepa", "paypal"][(h % 3) as usize],
            ["authorized", "captured", "declined"][(h % 7 / 3) as usize]
        )),
        "customers" if h.is_multiple_of(9) => None,
        _ => Some(format!(
            r#"{{"id":{n},"type":"{}","customer_id":"{key}","ok":{},"score":{},"tags":["{}"]}}"#,
            ["created", "updated", "viewed", "deleted"][(h % 4) as usize],
            !h.is_multiple_of(5),
            (h % 1000) as f64 / 1000.0,
            s.name
        )),
    };
    let headers = if value.is_some() {
        vec![
            Header::new("trace-id", Some(Bytes::from(format!("{h:016x}")))),
            Header::new("source", Some(Bytes::from_static(b"checkout-api"))),
        ]
    } else {
        Vec::new()
    };
    let record = Record {
        topic: s.name.to_string(),
        partition,
        offset,
        timestamp: ts,
        timestamp_type: TimestampType::Create,
        headers,
        key: Some(Bytes::from(key)),
        value: value.map(Bytes::from),
    };
    let mut decoded = DecodedRecord {
        key: JsonDecoder.decode(s.name, &[], key.as_bytes(), true),
        value: record
            .value
            .as_deref()
            .and_then(|v| JsonDecoder.decode(s.name, &[], v, false)),
        record,
    };
    if s.name == "orders"
        && let Some(v) = &mut decoded.value
    {
        v.schema = Some(SchemaInfo {
            format: "avro".into(),
            id: Some(42),
            source: Some("prefix-v0".into()),
            subject: Some("orders-value".into()),
            version: Some(3),
            ..SchemaInfo::default()
        });
    }
    decoded
}

/// FNV-1a, for stable pseudo-random choices.
fn hash(s: &str) -> u64 {
    s.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermarks_grow_and_partitions_add_up() {
        let d = Demo::new();
        let a = d.topics_at(T0);
        let b = d.topics_at(T0 + 10.0);
        for (x, y) in a.iter().zip(&b) {
            assert!(y.high_watermark_sum >= x.high_watermark_sum, "{}", x.name);
        }
        let orders = d.topic_at("orders", T0).unwrap();
        assert_eq!(orders.partitions.len(), 12);
        let sum: u64 = orders.partitions.iter().map(|p| p.records()).sum();
        let row = a.iter().find(|t| t.name == "orders").unwrap();
        let diff = sum.abs_diff(row.records.unwrap());
        assert!(diff <= 12, "rounding only: {diff}");
    }

    #[test]
    fn group_lag_is_consistent() {
        let d = Demo::new();
        let g = d.group_at("billing", T0).unwrap();
        let row = d
            .groups_at(T0)
            .into_iter()
            .find(|r| r.name == "billing")
            .unwrap();
        assert!((g.total_lag() - row.lag.unwrap()).abs() <= g.offsets.len() as i64);
        assert_eq!(g.members.len(), 3);
        let assigned: usize = g
            .members
            .iter()
            .flat_map(|m| &m.assignment)
            .map(|(_, ps)| ps.len())
            .sum();
        assert_eq!(assigned, g.offsets.len());
        let analytics = d.group_at("analytics", T0).unwrap();
        assert!(
            analytics.offsets.iter().any(|o| o.committed.is_none()),
            "audit G5 case"
        );
    }

    #[test]
    fn records_tail_without_duplicates() {
        let d = Demo::new();
        let first = d.records_until("orders", T0).unwrap();
        assert_eq!(first.len(), 150);
        let next = d.records_until("orders", T0 + 2.0).unwrap();
        assert!(!next.is_empty() && next.len() <= 13);
        assert!(d.records_until("nope", T0).is_err());
        let json: serde_json::Value =
            serde_json::from_slice(first[0].record.value.as_deref().unwrap()).unwrap();
        assert!(json.get("order_id").is_some());
    }
}
