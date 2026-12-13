//! Contract tests through a real rmcp client over an in-process duplex
//! transport (RFC 0004 "Testing").
//!
//! Tests that need a broker read KAF_TEST_BROKERS (e.g. localhost:9092) and
//! are skipped when it is unset.

use std::collections::BTreeSet;

use kaf_core::config::Config;
use kaf_mcp::{KafServer, Options, Selection, Tier};
use rmcp::model::{
    CallToolRequestParams, CallToolResult, GetPromptRequestParams, JsonObject, Tool,
};
use rmcp::service::RunningService;
use rmcp::{RoleClient, ServiceExt};
use serde_json::{Value, json};

const CFG: &str = "current-cluster: dev
clusters:
  - {name: dev, brokers: ['127.0.0.1:1']}
  - {name: staging, brokers: ['127.0.0.1:1'], mcp: {access: write}}
  - {name: prod, brokers: ['127.0.0.1:1'], read-only: true, schema-registry-url: 'http://u:secret@sr:8081'}
";

type Client = RunningService<RoleClient, ()>;

#[path = "mcp/schema_compatibility.rs"]
mod schema_compatibility;
#[path = "mcp/schema_dependency_retry.rs"]
mod schema_dependency_retry;
#[path = "mcp/schema_lists.rs"]
mod schema_lists;
#[path = "mcp/schema_registration.rs"]
mod schema_registration;

async fn connect_server(server: KafServer) -> Client {
    let (server_io, client_io) = tokio::io::duplex(1 << 16);
    tokio::spawn(async move {
        if let Ok(running) = server.serve(server_io).await {
            let _ = running.waiting().await;
        }
    });
    ().serve(client_io).await.expect("client handshake")
}

async fn connect(config: &str, sel: Selection, tier: Tier) -> Client {
    let config = Config::parse(config).expect("config");
    let server = KafServer::new(
        &config,
        &sel,
        Options {
            tier: Some(tier),
            audit_log: None,
        },
    )
    .expect("server");
    connect_server(server).await
}

fn names(tools: &[Tool]) -> BTreeSet<String> {
    tools.iter().map(|t| t.name.to_string()).collect()
}

async fn call(client: &Client, name: &'static str, args: Value) -> CallToolResult {
    let Value::Object(args) = args else {
        panic!("args must be an object")
    };
    client
        .call_tool(CallToolRequestParams::new(name).with_arguments(args))
        .await
        .expect("tools/call")
}

fn text(r: &CallToolResult) -> String {
    r.content
        .iter()
        .filter_map(|c| c.as_text().map(|t| t.text.clone()))
        .collect::<Vec<_>>()
        .join("\n")
}

const READ: [&str; 14] = [
    "list_clusters",
    "cluster_info",
    "list_topics",
    "describe_topic",
    "partition_for",
    "topic_lag",
    "list_groups",
    "describe_group",
    "consume",
    "get_record",
    "list_schemas",
    "get_schema",
    "check_compatibility",
    "diagnose",
];
const WRITE: [&str; 5] = [
    "produce",
    "create_topic",
    "alter_topic_config",
    "reset_group_offsets",
    "register_schema",
];
const ADMIN: [&str; 5] = [
    "delete_topic",
    "delete_records",
    "delete_group",
    "delete_group_offsets",
    "delete_schema",
];

#[tokio::test]
async fn tools_listed_per_tier() {
    let set = |groups: &[&[&str]]| -> BTreeSet<String> {
        groups
            .iter()
            .flat_map(|g| g.iter().map(|s| s.to_string()))
            .collect()
    };
    let dev = || Selection::default();

    let c = connect(CFG, dev(), Tier::Read).await;
    let tools = c.list_all_tools().await.unwrap();
    assert_eq!(names(&tools), set(&[&READ]));
    for t in &tools {
        let a = t.annotations.as_ref().unwrap();
        assert_eq!(a.read_only_hint, Some(true), "{}", t.name);
        assert!(t.output_schema.is_some(), "{}", t.name);
        assert!(t.title.is_some(), "{}", t.name);
    }

    let c = connect(CFG, dev(), Tier::Write).await;
    let tools = c.list_all_tools().await.unwrap();
    assert_eq!(names(&tools), set(&[&READ, &WRITE]));

    let c = connect(CFG, dev(), Tier::Admin).await;
    let tools = c.list_all_tools().await.unwrap();
    assert_eq!(names(&tools), set(&[&READ, &WRITE, &ADMIN]));
    for t in &tools {
        let a = t.annotations.as_ref().unwrap();
        if ADMIN.contains(&t.name.as_ref()) {
            assert_eq!(a.read_only_hint, Some(false));
            assert_eq!(a.destructive_hint, Some(true), "{}", t.name);
        }
    }
    // Deleting "latest" twice deletes two versions: not idempotent.
    let delete = tools.iter().find(|t| t.name == "delete_schema").unwrap();
    let a = delete.annotations.as_ref().unwrap();
    assert_eq!(
        (a.read_only_hint, a.destructive_hint, a.idempotent_hint),
        (Some(false), Some(true), Some(false))
    );
    let produce = tools.iter().find(|t| t.name == "produce").unwrap();
    let a = produce.annotations.as_ref().unwrap();
    assert_eq!(
        (a.read_only_hint, a.destructive_hint, a.idempotent_hint),
        (Some(false), Some(false), Some(false))
    );
}

#[tokio::test]
async fn cluster_config_caps_the_tier() {
    // --allow-admin, but prod is read-only and staging allows write.
    let prod = Selection {
        cluster: Some("prod".into()),
        ..Default::default()
    };
    let c = connect(CFG, prod, Tier::Admin).await;
    assert_eq!(c.list_all_tools().await.unwrap().len(), READ.len());
    // Hidden tools are rejected with an explanation, not executed.
    let r = call(&c, "delete_topic", json!({"topic": "x"})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(
        text(&r).contains("--allow-admin") || text(&r).contains("tier"),
        "{}",
        text(&r)
    );

    let staging = Selection {
        cluster: Some("staging".into()),
        ..Default::default()
    };
    let c = connect(CFG, staging, Tier::Admin).await;
    assert_eq!(
        c.list_all_tools().await.unwrap().len(),
        READ.len() + WRITE.len()
    );
}

#[tokio::test]
async fn single_cluster_tools_have_no_cluster_argument() {
    let c = connect(CFG, Selection::default(), Tier::Admin).await;
    for t in c.list_all_tools().await.unwrap() {
        let props = t.input_schema.get("properties").and_then(Value::as_object);
        assert!(
            props.is_none_or(|p| !p.contains_key("cluster")),
            "{} exposes cluster",
            t.name
        );
    }
}

#[tokio::test]
async fn multi_cluster_argument_is_restricted_per_tier() {
    let all = Selection {
        all_clusters: true,
        ..Default::default()
    };
    let c = connect(CFG, all, Tier::Admin).await;
    let tools = c.list_all_tools().await.unwrap();
    let cluster_enum = |name: &str| -> Vec<String> {
        let t = tools.iter().find(|t| t.name == name).unwrap();
        t.input_schema["properties"]["cluster"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    };
    assert_eq!(cluster_enum("list_topics"), ["dev", "staging", "prod"]);
    assert_eq!(cluster_enum("produce"), ["dev", "staging"]);
    assert_eq!(cluster_enum("delete_topic"), ["dev"]);

    // Calling a write tool on the read-only cluster is a tool error.
    let r = call(
        &c,
        "produce",
        json!({"cluster": "prod", "topic": "t", "records": [{"value": "v"}]}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("read-only"), "{}", text(&r));

    let r = call(&c, "list_clusters", json!({})).await;
    assert_eq!(r.is_error, Some(false));
    let s = r.structured_content.clone().unwrap();
    let clusters = s["clusters"].as_array().unwrap();
    assert_eq!(clusters.len(), 3);
    assert_eq!(clusters[0]["name"], "dev");
    assert_eq!(clusters[0]["default"], true);
    assert_eq!(clusters[1]["access"], "write");
    assert_eq!(clusters[2]["access"], "read");
    assert_eq!(clusters[2]["schema_registry"], true);
    assert!(
        !s.to_string().contains("secret"),
        "credentials must never be returned"
    );
    assert!(text(&r).contains("3 clusters"));
}

#[tokio::test]
async fn partition_for_without_broker() {
    let c = connect(CFG, Selection::default(), Tier::Read).await;
    let r = call(
        &c,
        "partition_for",
        json!({"topic": "orders", "key": "customer-42", "partitions": 12}),
    )
    .await;
    assert_eq!(r.is_error, Some(false), "{}", text(&r));
    let s = r.structured_content.clone().unwrap();
    let java = kaf_core::partition::Partitioner::Java.partition(b"customer-42", 12);
    let default = s["placements"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["default"] == true)
        .unwrap();
    assert_eq!(default["partitioner"], "java");
    assert_eq!(default["partition"], java);
    assert!(
        text(&r).contains(&format!("partition {java} of 12")),
        "{}",
        text(&r)
    );

    let r = call(
        &c,
        "partition_for",
        json!({"topic": "orders", "key": "k", "partitions": 3, "partitioner": "nope"}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));
}

#[tokio::test]
async fn errors_are_tool_errors_with_hints() {
    let c = connect(CFG, Selection::default(), Tier::Admin).await;

    // Invalid arguments.
    let r = call(&c, "list_topics", json!({"fliter": "x"})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("hint:"), "{}", text(&r));

    // Operations whose kaf-client support has not landed yet.
    let r = call(&c, "list_schemas", json!({})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("Schema Registry"), "{}", text(&r));

    // Deletions validate arguments first.
    let r = call(
        &c,
        "reset_group_offsets",
        json!({"group": "g", "topics": ["t"], "to": "soon"}),
    )
    .await;
    assert!(text(&r).contains("invalid offset"), "{}", text(&r));

    // Unreachable cluster: a connection error with a hint, within the deadline.
    let r = call(&c, "list_topics", json!({})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("hint:"), "{}", text(&r));

    // diagnose reports the failing step as data, not as a tool error.
    let r = call(&c, "diagnose", json!({})).await;
    assert_eq!(r.is_error, Some(false), "{}", text(&r));
    let s = r.structured_content.clone().unwrap();
    assert_eq!(s["status"], "fail");
    assert!(text(&r).contains("failed"), "{}", text(&r));

    // Unknown tools are protocol errors.
    let mut args = JsonObject::new();
    args.insert("x".into(), Value::Null);
    assert!(
        c.call_tool(CallToolRequestParams::new("nope").with_arguments(args))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn connections_go_through_via() {
    // A SOCKS5 proxy that refuses every connection and records the target:
    // the broker is reached through it, and the failure is a tool error.
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (seen_tx, mut seen_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let seen = seen_tx.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 512];
                let Ok(n) = sock.read(&mut buf).await else {
                    return;
                };
                // Greeting: pick "no authentication" (or user/password if offered only).
                let method = if buf[2..n].contains(&0) { 0 } else { 2 };
                let _ = sock.write_all(&[5, method]).await;
                if method == 2 {
                    let Ok(_) = sock.read(&mut buf).await else {
                        return;
                    };
                    let _ = sock.write_all(&[1, 0]).await;
                }
                let Ok(n) = sock.read(&mut buf).await else {
                    return;
                };
                if n > 5 && buf[3] == 3 {
                    let len = buf[4] as usize;
                    let host = String::from_utf8_lossy(&buf[5..5 + len]).to_string();
                    let _ = seen.send(host);
                }
                // 0x05: connection refused.
                let _ = sock.write_all(&[5, 5, 0, 1, 0, 0, 0, 0, 0, 0]).await;
            });
        }
    });
    let sel = Selection {
        brokers: Some(vec!["kafka.invalid:9092".into()]),
        via: Some(format!("socks5://{addr}")),
        ..Default::default()
    };
    let c = connect("", sel, Tier::Read).await;
    let r = call(&c, "list_topics", json!({})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("hint:"), "{}", text(&r));
    let host = tokio::time::timeout(std::time::Duration::from_secs(5), seen_rx.recv())
        .await
        .expect("the proxy was used")
        .unwrap();
    assert_eq!(host, "kafka.invalid");

    // The Schema Registry goes through the same tunnel.
    let sel = Selection {
        brokers: Some(vec!["kafka.invalid:9092".into()]),
        via: Some(format!("socks5://{addr}")),
        schema_registry: Some("http://registry.invalid:8081".into()),
        ..Default::default()
    };
    let c = connect("", sel, Tier::Read).await;
    let r = call(&c, "list_schemas", json!({})).await;
    assert_eq!(r.is_error, Some(true), "{}", text(&r));
    let mut hosts = Vec::new();
    while let Ok(Some(h)) =
        tokio::time::timeout(std::time::Duration::from_secs(5), seen_rx.recv()).await
    {
        hosts.push(h);
        if hosts.iter().any(|h| h == "registry.invalid") {
            break;
        }
    }
    assert!(hosts.iter().any(|h| h == "registry.invalid"), "{hosts:?}");
    let sel = Selection {
        via: Some("carrier-pigeon://x".into()),
        ..Default::default()
    };
    let c = connect("", sel, Tier::Read).await;
    let r = call(&c, "list_topics", json!({})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("via"), "{}", text(&r));
}

#[tokio::test]
async fn prompts_and_resources() {
    let c = connect(CFG, Selection::default(), Tier::Read).await;
    let prompts = c.list_all_prompts().await.unwrap();
    let names: Vec<&str> = prompts.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(
        names,
        ["investigate-lag", "inspect-topic", "debug-connectivity"]
    );

    let mut args = JsonObject::new();
    args.insert("topic".into(), "orders".into());
    let p = c
        .get_prompt(GetPromptRequestParams::new("inspect-topic").with_arguments(args))
        .await
        .unwrap();
    let body = serde_json::to_string(&p.messages).unwrap();
    assert!(body.contains("orders") && body.contains("describe_topic"));

    let resources = c.list_all_resources().await.unwrap();
    let uris: Vec<&str> = resources.iter().map(|r| r.uri.as_str()).collect();
    assert_eq!(uris, ["kaf://clusters", "kaf://dev/topics"]);
    let r = c
        .read_resource(rmcp::model::ReadResourceRequestParams::new(
            "kaf://clusters",
        ))
        .await
        .unwrap();
    let json = serde_json::to_string(&r.contents).unwrap();
    assert!(json.contains("dev"));
}

#[tokio::test]
async fn tool_descriptions_snapshot() {
    // Tool names, descriptions, annotations and schemas are prompt surface:
    // changes must be reviewed (cargo insta review).
    let c = connect(CFG, Selection::default(), Tier::Admin).await;
    let tools = c.list_all_tools().await.unwrap();
    insta::assert_json_snapshot!("tools", tools);
    let prompts = c.list_all_prompts().await.unwrap();
    insta::assert_json_snapshot!("prompts", prompts);
}

// ------------------------------------------------------------ against a broker

fn brokers() -> Option<String> {
    let b = std::env::var("KAF_TEST_BROKERS")
        .ok()
        .filter(|b| !b.is_empty());
    if b.is_none() {
        eprintln!("skipped: set KAF_TEST_BROKERS (e.g. localhost:9092) to run");
    }
    b
}

async fn broker_client(tier: Tier) -> Option<Client> {
    let brokers = brokers()?;
    let sel = Selection {
        brokers: Some(vec![brokers]),
        ..Default::default()
    };
    Some(connect("", sel, tier).await)
}

/// A session on a fake registry: dummy broker, admin tier.
async fn registry_session(server: &kaf_testkit::registry::Mock) -> Client {
    connect(
        "",
        Selection {
            brokers: Some(vec!["127.0.0.1:1".into()]),
            schema_registry: Some(server.url.clone()),
            ..Default::default()
        },
        Tier::Admin,
    )
    .await
}

fn ok(r: &CallToolResult) -> Value {
    assert_eq!(r.is_error, Some(false), "{}", text(r));
    r.structured_content.clone().expect("structured content")
}

/// RFC 0010: a read that fetches even part of its records reports "broker".
/// Opening a cache-backed stream does not yet tell us which source it used.
#[tokio::test]
async fn consume_reports_cold_warm_and_partial_cache_reads() {
    let Some(brokers) = brokers() else { return };
    let guard = kaf_testkit::Cleanup::new(&brokers);
    let topic = guard.topic(kaf_testkit::unique("mcp-it"));
    let dir = tempfile::tempdir().unwrap();
    let cfg = json!({"cache": {"dir": dir.path()}}).to_string();
    let sel = Selection {
        brokers: Some(vec![brokers]),
        ..Default::default()
    };
    let c = connect(&cfg, sel, Tier::Admin).await;
    let created = ok(&call(&c, "create_topic", json!({"name": topic, "partitions": 1})).await);
    assert_eq!(created["created"], true);

    let read = json!({"topic": topic});
    // The server honors KAF_CACHE even with a cache dir in the config.
    let mode = std::env::var("KAF_CACHE").ok().and_then(|v| v.parse().ok());
    let mut warm_source = if mode == Some(kaf_core::cache::CacheMode::Off) {
        "broker"
    } else {
        "cache"
    };
    for (count, value) in [(1, "first"), (2, "second")] {
        let write = json!({"topic": topic, "records": [{"value": value}]});
        let sent = ok(&call(&c, "produce", write).await);
        assert_eq!(sent["results"][0]["offset"], count - 1);
        if count == 1 {
            let description = ok(&call(&c, "describe_topic", read.clone()).await);
            if description["topic_id"].is_null() {
                assert_eq!(std::env::var("KAF_TEST_NO_TOPIC_IDS").as_deref(), Ok("1"));
                warm_source = "broker";
            }
        }
        // First pass: cold or a cached prefix plus one fresh record.
        let fresh = ok(&call(&c, "consume", read.clone()).await);
        assert_eq!(fresh["source"], "broker", "{fresh}");
        assert_eq!(fresh["records"].as_array().unwrap().len(), count);
        assert_eq!(fresh["records"][count - 1]["value"], value);
        let warm = ok(&call(&c, "consume", read.clone()).await);
        assert_eq!(warm["source"], warm_source, "{warm}");
        assert_eq!(warm["records"], fresh["records"]);
    }
}

#[tokio::test]
async fn topic_tools_against_broker() {
    let Some(c) = broker_client(Tier::Admin).await else {
        return;
    };
    // Deletes the topic and group when the test ends, also on failure.
    let guard = kaf_testkit::Cleanup::new(&std::env::var("KAF_TEST_BROKERS").unwrap_or_default());
    let topic = guard.topic(kaf_testkit::unique("mcp-it"));

    // Dry run validates on the broker and creates nothing.
    let s = ok(&call(
        &c,
        "create_topic",
        json!({"name": topic, "partitions": 3, "dry_run": true}),
    )
    .await);
    assert_eq!(s["created"], false);
    let s = ok(&call(&c, "list_topics", json!({"filter": topic})).await);
    assert_eq!(s["total"], 0);

    let s = ok(&call(
        &c,
        "create_topic",
        json!({"name": topic, "partitions": 3, "configs": {"retention.ms": "3600000"}}),
    )
    .await);
    assert_eq!(s["created"], true);
    assert_eq!(s["partitions"], 3);
    let r = call(&c, "create_topic", json!({"name": topic})).await;
    assert_eq!(r.is_error, Some(true), "already exists");

    // Metadata can take a moment to propagate.
    let mut listed = Value::Null;
    for _ in 0..20 {
        listed = ok(&call(&c, "list_topics", json!({"filter": topic})).await);
        if listed["total"] == 1 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    assert_eq!(listed["topics"][0]["name"], topic.as_str());
    assert_eq!(listed["topics"][0]["partitions"], 3);
    assert_eq!(listed["truncated"], false);
    assert_eq!(listed["cluster"], "local");

    // Pagination with a limit of 1.
    let s = ok(&call(&c, "list_topics", json!({"filter": "*", "limit": 1})).await);
    if s["total"].as_u64().unwrap() > 1 {
        assert_eq!(s["truncated"], true);
        let cursor = s["next_cursor"].as_str().unwrap().to_string();
        let s2 = ok(&call(
            &c,
            "list_topics",
            json!({"filter": "*", "limit": 1, "cursor": cursor}),
        )
        .await);
        assert!(s2["topics"][0]["name"].as_str().unwrap() > cursor.as_str());
    }

    let s = ok(&call(&c, "describe_topic", json!({"topic": topic})).await);
    assert_eq!(s["partitions"].as_array().unwrap().len(), 3);
    assert_eq!(s["approx_records"], 0);
    let retention = s["configs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "retention.ms")
        .expect("override listed");
    assert_eq!(retention["value"], "3600000");
    assert_eq!(retention["source"], "topic");

    let s = ok(&call(
        &c,
        "alter_topic_config",
        json!({"topic": topic, "set": {"retention.ms": "7200000"}, "dry_run": true}),
    )
    .await);
    assert_eq!(s["changes"][0]["before"], "3600000");
    assert_eq!(s["changes"][0]["after"], "7200000");
    let s = ok(&call(
        &c,
        "alter_topic_config",
        json!({"topic": topic, "set": {"cleanup.policy": "compact,delete"}, "delete": ["retention.ms"]}),
    )
    .await);
    assert_eq!(s["applied"], true);
    // alter_topic_config waits until the change is visible, so a describe
    // right after it sees it.
    let d = ok(&call(&c, "describe_topic", json!({"topic": topic})).await);
    let names: Vec<&str> = d["configs"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["source"] == "topic")
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["cleanup.policy"], "incremental: audit T1/T2");

    let s = ok(&call(&c, "partition_for", json!({"topic": topic, "key": "k"})).await);
    assert_eq!(s["partitions"], 3);
    let s = ok(&call(&c, "diagnose", json!({})).await);
    assert_ne!(s["status"], "fail", "{s}");
    let s = ok(&call(&c, "cluster_info", json!({})).await);
    assert!(!s["brokers"].as_array().unwrap().is_empty());

    let s = ok(&call(
        &c,
        "delete_records",
        json!({"topic": topic, "before": "end"}),
    )
    .await);
    assert_eq!(s["dry_run"], true);
    assert_eq!(s["partitions"].as_array().unwrap().len(), 3);

    let r = call(
        &c,
        "partition_for",
        json!({"topic": "mcp-does-not-exist", "key": "k"}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));
    let r = call(&c, "describe_topic", json!({"topic": "mcp-does-not-exist"})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("list_topics"), "{}", text(&r));

    // Records: produce (keyed, keyless, tombstone, binary), then read back.
    let s = ok(&call(
        &c,
        "produce",
        json!({"topic": topic, "dry_run": true,
        "records": [{"key": "k1", "value": "x"}]}),
    )
    .await);
    let k1 = kaf_core::partition::Partitioner::Java.partition(b"k1", 3);
    let other = (k1 + 1) % 3;
    assert_eq!(s["results"][0]["partition"], k1);
    assert!(s["results"][0]["offset"].is_null());
    let s = ok(&call(&c, "produce", json!({"topic": topic, "records": [
        {"key": "k1", "value": "{\"amount\": 12.5}", "headers": [{"key": "trace", "value": "abc"}]},
        {"key": "k1", "value": "hello"},
        {"key": "k1", "value": null},
        {"key": "YjE=", "value": "/wA=", "encoding": "base64", "partition": other},
        // The topic is compacted by now: keys are required.
        {"key": "big", "value": "x".repeat(10_000)}
    ]})).await);
    let results = s["results"].as_array().unwrap();
    assert_eq!(results.len(), 5);
    assert_eq!(results[0]["partition"], k1);
    assert_eq!(results[3]["partition"], other);
    assert!(results.iter().all(|r| r["offset"].is_i64()), "{s}");
    let r = call(
        &c,
        "produce",
        json!({"topic": topic, "records": [{"value": "v", "partition": 9}]}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));

    let s = ok(&call(&c, "consume", json!({"topic": topic, "key": "k1"})).await);
    let recs = s["records"].as_array().unwrap();
    assert_eq!(recs.len(), 3, "{s}");
    assert_eq!(recs[0]["value"]["amount"], 12.5);
    assert_eq!(recs[0]["value_encoding"], "json");
    assert_eq!(recs[0]["headers"][0]["value"], "abc");
    assert_eq!(recs[1]["value"], "hello");
    assert!(recs[2]["value"].is_null(), "tombstone");
    assert_eq!(s["truncated"], false);
    assert_eq!(
        s["positions"].as_array().unwrap().len(),
        1,
        "key routes to one partition"
    );

    let s = ok(&call(
        &c,
        "consume",
        json!({"topic": topic, "partitions": [other]}),
    )
    .await);
    assert_eq!(s["records"][0]["key"], "b1");
    assert_eq!(s["records"][0]["value"], "/wA=");
    assert_eq!(s["records"][0]["value_encoding"], "base64");

    let s = ok(&call(
        &c,
        "consume",
        json!({"topic": topic, "limit": 1, "max_value_bytes": 16, "grep": "^x+$"}),
    )
    .await);
    let big = &s["records"][0];
    assert_eq!(big["value_truncated"], true);
    assert_eq!(big["value_bytes"], 10_000);
    assert_eq!(big["value"].as_str().unwrap().len(), 16);

    let s = ok(&call(&c, "consume", json!({"topic": topic, "limit": 2})).await);
    assert_eq!(s["records"].as_array().unwrap().len(), 2);
    assert_eq!(s["truncated"], true);

    let full = ok(&call(
        &c,
        "get_record",
        json!({"topic": topic, "partition": big["partition"], "offset": big["offset"]}),
    )
    .await);
    assert_eq!(full["record"]["value"].as_str().unwrap().len(), 10_000);
    let r = call(
        &c,
        "get_record",
        json!({"topic": topic, "partition": other, "offset": 99}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("not written yet"), "{}", text(&r));

    // Groups: an admin commit creates the group without joining it.
    let group = guard.group(kaf_testkit::unique("mcp-it-group"));
    let s = ok(&call(
        &c,
        "reset_group_offsets",
        json!({"group": group, "topics": [topic], "to": "earliest"}),
    )
    .await);
    assert_eq!(s["dry_run"], true);
    assert_eq!(s["partitions"].as_array().unwrap().len(), 3);
    let s = ok(&call(
        &c,
        "reset_group_offsets",
        json!({"group": group, "topics": [topic], "to": "earliest", "dry_run": false}),
    )
    .await);
    assert_eq!(s["applied"], true);
    let s = ok(&call(&c, "describe_group", json!({"group": group})).await);
    assert_eq!(s["total_lag"], 5, "{s}");
    assert_eq!(s["offsets"].as_array().unwrap().len(), 3);
    let s = ok(&call(&c, "topic_lag", json!({"topic": topic})).await);
    assert_eq!(s["groups"][0]["group"], group.as_str());
    assert_eq!(s["groups"][0]["lag"], 5);
    let s = ok(&call(
        &c,
        "list_groups",
        json!({"filter": group, "with_lag": true}),
    )
    .await);
    assert_eq!(s["groups"][0]["lag"], 5, "{s}");
    let d = ok(&call(&c, "describe_topic", json!({"topic": topic})).await);
    assert_eq!(d["groups"][0]["group"], group.as_str());
    let s = ok(&call(
        &c,
        "reset_group_offsets",
        json!({"group": group, "topics": [topic], "to": "+1", "partitions": [2], "dry_run": false}),
    )
    .await);
    assert_eq!(s["partitions"][0]["new"], 1);
    let s = ok(&call(
        &c,
        "delete_group_offsets",
        json!({"group": group, "topic": topic, "dry_run": false}),
    )
    .await);
    assert_eq!(s["deleted"], true);
    // Brokers before Kafka 3.x drop an empty group together with its last
    // offsets (docs/broker-compat.md); newer ones keep it until deleted.
    let r = call(&c, "describe_group", json!({"group": group})).await;
    if r.is_error != Some(true) {
        let s = ok(&call(&c, "delete_group", json!({"group": group})).await);
        assert_eq!(s["deleted"], false);
        let s = ok(&call(
            &c,
            "delete_group",
            json!({"group": group, "dry_run": false}),
        )
        .await);
        assert_eq!(s["deleted"], true);
        let r = call(&c, "describe_group", json!({"group": group})).await;
        assert_eq!(r.is_error, Some(true));
    }

    // Deletion defaults to a dry run.
    let s = ok(&call(&c, "delete_topic", json!({"topic": topic})).await);
    assert_eq!(s["deleted"], false);
    assert!(
        ok(&call(&c, "describe_topic", json!({"topic": topic})).await)["name"] == topic.as_str()
    );
    let s = ok(&call(
        &c,
        "delete_topic",
        json!({"topic": topic, "dry_run": false}),
    )
    .await);
    assert_eq!(s["deleted"], true);
    let r = call(
        &c,
        "delete_topic",
        json!({"topic": "__consumer_offsets", "dry_run": false}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));
}

// ------------------------------------------------------- Schema Registry

#[tokio::test]
async fn ambiguous_schema_targets_are_rejected_before_mcp_lookups_or_writes() {
    let server = kaf_testkit::registry::serve(vec![]).await;
    let sel = Selection {
        brokers: Some(vec!["127.0.0.1:1".into()]),
        schema_registry: Some(server.url.clone()),
        ..Default::default()
    };
    let c = connect("", sel, Tier::Admin).await;
    for padded in [" :.other:orders", "orders "] {
        let deleted = call(
            &c,
            "delete_schema",
            json!({
                "subject":padded, "permanent":true, "dry_run":false
            }),
        )
        .await;
        assert_eq!(deleted.is_error, Some(true));
        assert!(text(&deleted).contains("ambiguous subject"), "{deleted:?}");
        assert!(server.recorded.requests.lock().unwrap().is_empty());
    }
    for padded in [" dep", "dep ", " :.other:dep", ":.:dep "] {
        for tool in ["register_schema", "check_compatibility"] {
            let mut args = json!({"subject":":.:orders", "schema":"\"int\"",
                "references":[{"name":"X", "subject":padded, "version":1}]});
            if tool == "register_schema" {
                args["dry_run"] = json!(false);
            }
            let result = call(&c, tool, args).await;
            assert_eq!(result.is_error, Some(true), "{padded:?}");
            assert!(text(&result).contains("ambiguous subject"), "{result:?}");
            assert!(server.recorded.requests.lock().unwrap().is_empty());
        }
    }
    for bad in [
        ":..:orders",
        ":..billing:orders",
        ":.src::.other:orders",
        ":.::.other:orders",
        ":.src:",
        ":.src:.",
    ] {
        let deleted = call(
            &c,
            "delete_schema",
            json!({"subject":bad,"permanent":true,"dry_run":false}),
        )
        .await;
        assert_eq!(deleted.is_error, Some(true));
        assert!(text(&deleted).contains("ambiguous subject"), "{deleted:?}");
        for tool in ["register_schema", "check_compatibility"] {
            for mut args in [
                json!({"subject":bad, "schema":"\"int\""}),
                json!({"subject":":.:orders", "schema":"\"int\"", "references":[{"name":"X", "subject":bad, "version":1}]}),
            ] {
                if tool == "register_schema" {
                    args["dry_run"] = json!(false);
                }
                let result = call(&c, tool, args).await;
                assert_eq!(result.is_error, Some(true));
                assert!(text(&result).contains("ambiguous subject"), "{result:?}");
            }
        }
        assert!(server.recorded.requests.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn schema_tools_distinguish_missing_subjects_from_failed_prerequisites() {
    use kaf_testkit::registry::{route, serve};
    for (status, body, lookup_miss, new_subject) in [
        (
            404,
            r#"{"error_code":40401,"message":"Subject not found"}"#,
            true,
            true,
        ),
        (
            404,
            r#"{"error_code":40402,"message":"Version not found"}"#,
            false,
            false,
        ),
        (
            404,
            r#"{"error_code":40403,"message":"Schema not found"}"#,
            true,
            false,
        ),
        (404, "route not found", false, false),
        (
            403,
            r#"{"error_code":40401,"message":"Denied"}"#,
            false,
            false,
        ),
    ] {
        let server = serve(vec![
            route("POST", "/subjects/lookup", status, body),
            route(
                "POST",
                "/subjects/lookup/versions",
                200,
                r#"{"id":7,"version":1}"#,
            ),
            route(
                "POST",
                "/subjects/check",
                404,
                r#"{"error_code":40403,"message":"Schema not found"}"#,
            ),
            route(
                "POST",
                "/compatibility/subjects/check/versions/latest",
                status,
                body,
            ),
            route(
                "GET",
                "/config/check",
                200,
                r#"{"compatibilityLevel":"BACKWARD"}"#,
            ),
        ])
        .await;
        let c = connect(&billing_cfg(&server.url), Selection::default(), Tier::Admin).await;
        let registration = call(
            &c,
            "register_schema",
            json!({
                "subject":":.:lookup", "schema":"\"int\"", "dry_run":false
            }),
        )
        .await;
        let dry_run = call(
            &c,
            "register_schema",
            json!({
                "subject":":.:check", "schema":"\"int\"", "dry_run":true
            }),
        )
        .await;
        let check = call(
            &c,
            "check_compatibility",
            json!({
                "subject":":.:check", "schema":"\"int\""
            }),
        )
        .await;
        assert_eq!(check.is_error, Some(true));
        assert_eq!(
            text(&check).contains("register_schema creates it"),
            new_subject,
            "{}",
            text(&check)
        );
        let assert_failure = |result: &CallToolResult| {
            let message = text(result);
            assert_eq!(result.is_error, Some(true), "{message}");
            assert!(message.contains(&format!("HTTP {status}")), "{message}");
            assert!(!message.contains("register_schema creates it"), "{message}");
            if status == 403 {
                assert!(message.contains("40401"), "{message}");
                let lower = message.to_lowercase();
                assert!(
                    !lower.contains("subject not found") && !lower.contains("no such subject"),
                    "{message}"
                );
            }
        };
        if lookup_miss {
            assert_eq!(ok(&registration)["registered"], true);
        } else {
            assert_failure(&registration);
        }
        if new_subject {
            assert_eq!(ok(&dry_run)["registered"], false);
            assert!(ok(&dry_run)["compatible"].is_null());
        } else {
            assert_failure(&dry_run);
            assert_failure(&check);
        }
        let reqs = requests(&server);
        assert_eq!(reqs.matches("POST /subjects/lookup ").count(), 1, "{reqs}");
        assert_eq!(
            reqs.matches("POST /subjects/lookup/versions ").count(),
            usize::from(lookup_miss),
            "{reqs}"
        );
        assert_eq!(
            reqs.matches("POST /compatibility/subjects/check/versions/latest?verbose=true ")
                .count(),
            2,
            "{reqs}"
        );
        assert!(!reqs.contains("POST /subjects/check/versions"), "{reqs}");
    }
}

fn first_lines(m: &kaf_testkit::registry::Mock) -> Vec<String> {
    m.recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|r| r.lines().next().unwrap_or_default().replace("%3A", ":"))
        .collect()
}

/// Control characters in a subject (also behind a nested qualifier) are
/// rejected before any request: URL construction would drop them and retarget
/// the call.
#[tokio::test]
async fn control_characters_in_subjects_are_rejected_without_requests() {
    let server = kaf_testkit::registry::serve(vec![]).await;
    let c = connect(&billing_cfg(&server.url), Selection::default(), Tier::Admin).await;
    for bad in [
        ":.::\t.prod:orders",
        ":.::\n.prod:orders",
        ":.::\r.prod:orders",
        "or\tders",
        "or\nders",
        "or\rders",
        ":.other:or\tders",
    ] {
        for (tool, args) in [
            ("get_schema", json!({"subject": bad})),
            (
                "delete_schema",
                json!({"subject": bad, "permanent": true, "dry_run": false}),
            ),
            (
                "check_compatibility",
                json!({"subject": bad, "schema": "\"int\""}),
            ),
            (
                "register_schema",
                json!({"subject": bad, "schema": "\"int\"", "dry_run": false}),
            ),
            (
                "check_compatibility",
                json!({"subject": ":.:orders", "schema": "\"int\"",
                       "references": [{"name": "X", "subject": bad, "version": 1}]}),
            ),
            (
                "register_schema",
                json!({"subject": ":.:orders", "schema": "\"int\"", "dry_run": false,
                       "references": [{"name": "X", "subject": bad, "version": 1}]}),
            ),
        ] {
            let r = call(&c, tool, args).await;
            assert_eq!(r.is_error, Some(true), "{tool} {bad:?}: {}", text(&r));
        }
    }
    assert!(
        first_lines(&server).is_empty(),
        "{:?}",
        first_lines(&server)
    );
}

/// A proxy 404 or an unrelated registry code on the latest-version read is a
/// failure, not a deleted subject; only subject-not-found drops the row.
#[tokio::test]
async fn list_schemas_propagates_failed_latest_reads() {
    use kaf_testkit::registry::serve_with;
    for (status, body, dropped) in [
        (404, "<html>proxy</html>", false),
        (
            404,
            r#"{"error_code":40403,"message":"Schema not found"}"#,
            false,
        ),
        (
            404,
            r#"{"error_code":40408,"message":"Config not found"}"#,
            false,
        ),
        (
            404,
            r#"{"error_code":40402,"message":"Version not found"}"#,
            false,
        ),
        (
            404,
            r#"{"error_code":40401,"message":"Subject not found"}"#,
            true,
        ),
    ] {
        let m = serve_with(move |method, target, _, _| match (method, target) {
            ("GET", t) if t.starts_with("/subjects?") || t == "/subjects" => {
                (200, r#"["a"]"#.into(), vec![])
            }
            ("GET", t) if t.starts_with("/subjects/a/versions/latest") => {
                (status, body.into(), vec![])
            }
            _ => (500, "unexpected".into(), vec![]),
        })
        .await;
        let cfg = format!(
            "current-cluster: dev\nclusters:\n  - name: dev\n    brokers: ['127.0.0.1:1']\n    schema-registry-url: '{}'\n",
            m.url
        );
        let c = connect(&cfg, Selection::default(), Tier::Read).await;
        let r = call(&c, "list_schemas", json!({})).await;
        if dropped {
            assert_eq!(ok(&r)["subjects"], json!([]), "{status} {body}");
        } else {
            assert_eq!(r.is_error, Some(true), "{status} {body}: {}", text(&r));
            // A failed route is not a missing subject: no list_schemas advice.
            assert!(
                !text(&r).contains("list_schemas"),
                "{status} {body}: {}",
                text(&r)
            );
            assert!(!text(&r).contains("hint:"), "{status} {body}: {}", text(&r));
        }
    }
}

/// check_compatibility reports the effective level: an older registry's
/// missing-override reply falls back to the global level, a denial does not.
#[tokio::test]
async fn compatibility_level_uses_the_effective_setting() {
    use kaf_testkit::registry::serve_with;
    for (override_status, override_body, level) in [
        (
            404,
            r#"{"error_code":40408,"message":"No config"}"#,
            json!("FULL"),
        ),
        (
            403,
            r#"{"error_code":40301,"message":"Denied"}"#,
            Value::Null,
        ),
    ] {
        let m = serve_with(move |method, target, _, _| {
            let path = target.split('?').next().unwrap_or_default();
            match (method, path) {
                ("GET", "/config/orders") => (override_status, override_body.into(), vec![]),
                ("GET", "/config") => (200, r#"{"compatibilityLevel":"FULL"}"#.into(), vec![]),
                ("POST", p) if p.starts_with("/compatibility/") => {
                    (200, r#"{"is_compatible":true}"#.into(), vec![])
                }
                _ => (500, "unexpected".into(), vec![]),
            }
        })
        .await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Read).await;
        let r = ok(&call(
            &c,
            "check_compatibility",
            json!({"subject": ":.:orders", "schema": "\"int\""}),
        )
        .await);
        assert_eq!(r["compatible"], true, "{r}");
        assert_eq!(r["level"], level, "{override_status}: {r}");
        let global = first_lines(&m)
            .iter()
            .any(|l| l.starts_with("GET /config HTTP") || l.starts_with("GET /config?"));
        assert_eq!(global, override_status == 404, "{:?}", first_lines(&m));
    }
}

/// A malformed GUID from an ID lookup is an invalid registry response, not
/// metadata to publish.
#[tokio::test]
async fn get_schema_by_id_rejects_a_malformed_guid() {
    use kaf_testkit::registry::serve_with;
    let m = serve_with(|method, target, _, _| {
        let path = target.split('?').next().unwrap_or_default();
        match (method, path) {
            ("GET", p) if p.ends_with("/schemas/ids/7") => (
                200,
                r#"{"schema":"\"int\"","guid":"bad-guid"}"#.into(),
                vec![],
            ),
            ("GET", p) if p.ends_with("/schemas/ids/7/versions") => {
                (200, r#"[{"subject":"orders","version":1}]"#.into(), vec![])
            }
            _ => (
                404,
                r#"{"error_code":40403,"message":"Schema not found"}"#.into(),
                vec![],
            ),
        }
    })
    .await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Read).await;
    let r = call(&c, "get_schema", json!({"id": 7})).await;
    assert_eq!(r.is_error, Some(true), "{}", text(&r));
    assert!(text(&r).contains("invalid schema GUID"), "{}", text(&r));
    assert!(!text(&r).contains("bad-guid"), "{}", text(&r));
    assert!(r.structured_content.is_none(), "{:?}", r.structured_content);
    let gets = first_lines(&m);
    assert_eq!(gets.len(), 1, "{gets:?}");
    assert!(
        gets[0].starts_with("GET /contexts/.billing/schemas/ids/7"),
        "{gets:?}"
    );
}

/// ID-only registration followed by a lookup that contradicts the submitted
/// writer is a conflict, never a registered result with an unknown version.
#[tokio::test]
async fn id_only_registration_with_a_conflicting_follow_up_is_fatal() {
    use kaf_testkit::registry::serve_with;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let guid_a = "11111111-1111-4111-8111-111111111111";
    let guid_b = "22222222-2222-4222-8222-222222222222";
    for (follow_schema, follow_guid, matches) in [
        (r#""long""#, guid_a, false),
        (r#""int""#, guid_b, false),
        (r#""int""#, guid_a, true),
    ] {
        let lookups = std::sync::Arc::new(AtomicUsize::new(0));
        let n = lookups.clone();
        let m = serve_with(move |method, target, _, _| {
            let path = target.split('?').next().unwrap_or_default();
            match (method, path) {
                ("POST", "/subjects/orders") => {
                    if n.fetch_add(1, Ordering::SeqCst) == 0 {
                        (
                            404,
                            r#"{"error_code":40403,"message":"Schema not found"}"#.into(),
                            vec![],
                        )
                    } else {
                        let body = json!({"subject":"orders","id":8,"version":2,
                            "schema": follow_schema, "guid": follow_guid})
                        .to_string();
                        (200, body, vec![])
                    }
                }
                ("POST", "/subjects/orders/versions") => {
                    (200, json!({"id":8,"guid":guid_a}).to_string(), vec![])
                }
                ("POST", p) if p.starts_with("/compatibility/") => {
                    (200, r#"{"is_compatible":true}"#.into(), vec![])
                }
                ("GET", "/subjects/orders/versions") => (200, "[1,2]".into(), vec![]),
                _ => (500, "unexpected".into(), vec![]),
            }
        })
        .await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Write).await;
        let r = call(
            &c,
            "register_schema",
            json!({"subject": ":.:orders", "schema": "\"int\"", "dry_run": false}),
        )
        .await;
        let why = format!("{follow_schema}/{follow_guid}: {}", text(&r));
        if matches {
            let result = ok(&r);
            assert_eq!(result["registered"], true, "{why}");
            assert_eq!(result["version"], 2, "{why}");
            assert_eq!(result["id"], 8, "{why}");
        } else {
            assert_eq!(r.is_error, Some(true), "{why}");
            assert!(text(&r).contains("conflicting writers"), "{why}");
            assert!(text(&r).contains("orders@2"), "{why}");
        }
        // Lookup, registration, then the follow-up at the same subject.
        let posts: Vec<String> = first_lines(&m)
            .into_iter()
            .filter(|l| l.starts_with("POST "))
            .map(|l| l.split('?').next().unwrap_or_default().to_string())
            .collect();
        assert_eq!(
            posts,
            [
                "POST /subjects/orders HTTP/1.1",
                "POST /subjects/orders/versions HTTP/1.1",
                "POST /subjects/orders HTTP/1.1",
            ],
            "{why}"
        );
    }
}

const ORDER_HISTORY: &str = "/subjects/orders/versions?deleted=true";
const ORDER_ACTIVE: &str = "/subjects/orders/versions";

/// Versions 1 and 2 are active; 3 is already soft-deleted. Give the DELETE
/// handler the full target, including the query.
async fn delete_registry(
    delete: impl Fn(&str) -> kaf_testkit::registry::Response + Send + Sync + 'static,
) -> kaf_testkit::registry::Mock {
    kaf_testkit::registry::serve_with(move |method, target, _, _| match (method, target) {
        ("GET", ORDER_HISTORY) => (200, "[1,2,3]".into(), vec![]),
        ("GET", ORDER_ACTIVE) => (200, "[1,2]".into(), vec![]),
        ("DELETE", _) => delete(target),
        _ => (500, "unexpected".into(), vec![]),
    })
    .await
}

fn delete_latest() -> Value {
    json!({"subject": ":.:orders", "version": "latest", "dry_run": false})
}

fn purge(version: Option<&str>) -> Value {
    let mut args = json!({"subject": ":.:orders", "permanent": true, "dry_run": false});
    if let Some(v) = version {
        args["version"] = json!(v);
    }
    args
}

fn assert_delete_trace(m: &kaf_testkit::registry::Mock, targets: &[&str]) {
    let mut expected = vec![
        format!("GET {ORDER_HISTORY} HTTP/1.1"),
        format!("GET {ORDER_ACTIVE} HTTP/1.1"),
    ];
    expected.extend(targets.iter().map(|t| format!("DELETE {t} HTTP/1.1")));
    assert_eq!(first_lines(m), expected);
}

fn assert_uncertain_delete(t: &str, why: &str) {
    assert!(t.contains("may already have been applied"), "{why}: {t}");
    assert!(
        t.contains("delete_schema (permanent=true, dry_run=true) with no version")
            && t.contains("explicit version number")
            && t.contains("never repeat \"latest\""),
        "{why}: {t}"
    );
    for wrong in ["diagnose", "retry", "get_schema"] {
        assert!(!t.contains(wrong), "{why}: {t}");
    }
}

fn failed(r: &CallToolResult, why: &str) -> String {
    assert_eq!(r.is_error, Some(true), "{why}: {}", text(r));
    text(r)
}

const ERR_503: &str = r#"{"error_code":50301,"message":"unavailable"}"#;
const ERR_403: &str = r#"{"error_code":40301,"message":"denied"}"#;
const ERR_408: &str = r#"{"error_code":40801,"message":"request timeout"}"#;
const ERR_REFERENCED: &str = r#"{"error_code":42206,"message":"schema is referenced"}"#;

/// An unusable or unanswered DELETE may have been applied; a refusal was not.
/// Only the former warns about repeating "latest".
#[tokio::test]
async fn delete_outcomes_are_classified_by_what_the_registry_knew() {
    use kaf_testkit::registry::{drop_reply, truncated_reply};
    let redirect = vec![("Location".into(), "/subjects/orders/versions/1".into())];
    for (why, reply) in [
        ("lost reply", drop_reply()),
        ("307", (307, "{}".into(), redirect)),
        ("503", (503, ERR_503.into(), vec![])),
        ("proxy 500", (500, "<html>proxy</html>".into(), vec![])),
        ("408", (408, ERR_408.into(), vec![])),
        ("malformed success", (200, "not json".into(), vec![])),
        ("truncated success", truncated_reply(200, "[2")),
    ] {
        let status = reply.0;
        let m = delete_registry(move |_| reply.clone()).await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
        let t = failed(&call(&c, "delete_schema", delete_latest()).await, why);
        assert_uncertain_delete(&t, why);
        if status >= 300 {
            assert!(t.contains(&format!("HTTP {status}")), "{why}: {t}");
        }
        assert_delete_trace(&m, &["/subjects/orders/versions/2"]);
    }
    let gone = r#"{"error_code":40402,"message":"gone"}"#;
    for (why, reply) in [
        ("403", (403, ERR_403.into(), vec![])),
        ("truncated 403", truncated_reply(403, ERR_403)),
        ("404", (404, gone.into(), vec![])),
    ] {
        let status = reply.0;
        let m = delete_registry(move |_| reply.clone()).await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
        let t = failed(&call(&c, "delete_schema", delete_latest()).await, why);
        assert!(!t.contains("may already have been applied"), "{why}: {t}");
        assert!(!t.contains("explicit version number"), "{why}: {t}");
        assert!(t.contains(&format!("HTTP {status}")), "{why}: {t}");
        if status == 403 {
            assert!(t.contains("lack permission; ask the user"), "{why}: {t}");
        }
        assert_delete_trace(&m, &["/subjects/orders/versions/2"]);
    }
    // A failed preflight read may be retried, but no other request is safe.
    let m = kaf_testkit::registry::serve_with(|_, _, _, _| (500, "{}".into(), vec![])).await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let t = failed(
        &call(&c, "delete_schema", delete_latest()).await,
        "preflight",
    );
    assert!(!t.contains("may already have been applied"), "{t}");
    let gets = first_lines(&m);
    let expected = format!("GET {ORDER_HISTORY} HTTP/1.1");
    assert!(
        !gets.is_empty() && gets.iter().all(|l| l == &expected),
        "{gets:?}"
    );
}

/// The DELETE of version 2 succeeds but reports another or no version: the
/// registry may have changed, so the outcome is uncertain and not repeated.
#[tokio::test]
async fn wrong_numbered_delete_receipts_are_uncertain() {
    for (why, receipt) in [("other version", "3"), ("zero", "0"), ("negative", "-1")] {
        let m = delete_registry(move |_| (200, receipt.into(), vec![])).await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
        let t = failed(&call(&c, "delete_schema", delete_latest()).await, why);
        // The registry's own message says "before retrying", so the generic
        // uncertainty helper (which forbids the word) does not apply.
        assert!(t.contains("unexpected deleted version"), "{why}: {t}");
        assert!(t.contains("may already have been applied"), "{why}: {t}");
        assert!(
            t.contains("explicit version number") && t.contains("never repeat \"latest\""),
            "{why}: {t}"
        );
        for wrong in ["diagnose", "get_schema"] {
            assert!(!t.contains(wrong), "{why}: {t}");
        }
        assert_delete_trace(&m, &["/subjects/orders/versions/2"]);
    }
}

#[tokio::test]
async fn delete_connection_refused_after_preflight_is_not_a_lost_reply() {
    // Both GETs succeed on separate connections. There is no listener left
    // for the DELETE, so unlike a dropped reply it cannot have been applied.
    let m = kaf_testkit::registry::serve_with_connection_limit(2, |_, _, _, _| {
        (
            200,
            "[1,2]".into(),
            vec![("Connection".into(), "close".into())],
        )
    })
    .await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let t = failed(&call(&c, "delete_schema", delete_latest()).await, "unsent");
    assert_delete_trace(&m, &[]);
    assert!(t.contains("unreachable") && t.contains("diagnose"), "{t}");
    assert!(!t.contains("may already have been applied"), "{t}");
    assert!(!t.contains("explicit version number"), "{t}");
}

/// Deleting a schema that others still reference is refused with 422/42206:
/// advice is about the references, not about schema syntax.
#[tokio::test]
async fn referenced_schema_deletions_point_at_the_references() {
    for (args, target) in [
        (delete_latest(), "/subjects/orders/versions/2"),
        (
            json!({"subject": ":.:orders", "dry_run": false}),
            "/subjects/orders",
        ),
    ] {
        let m = delete_registry(|_| (422, ERR_REFERENCED.into(), vec![])).await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
        let t = failed(&call(&c, "delete_schema", args).await, "referenced");
        assert!(t.contains("HTTP 422") && t.contains("42206"), "{t}");
        assert!(
            t.contains("referencedby") && t.contains("update the referencing schemas"),
            "{t}"
        );
        assert!(!t.contains("used_by") && !t.contains("get_schema"), "{t}");
        assert!(!t.contains("syntax") && !t.contains("schema_type"), "{t}");
        assert!(!t.contains("may already have been applied"), "{t}");
        assert_delete_trace(&m, &[target]);
    }
}

/// A DELETE submits no schema to diagnose, even if the server responds
/// with a code that usually means an invalid or incompatible schema.
#[tokio::test]
async fn other_unprocessable_delete_refusals_carry_no_schema_advice() {
    for (status, body, expected) in [
        (
            422,
            r#"{"error_code":42201,"message":"bad"}"#,
            "deletion refused; check the subject and version (HTTP 422, error 42201)",
        ),
        (
            409,
            "{}",
            "deletion conflicts with registry state; check the subject and version (HTTP 409)",
        ),
        (
            409,
            r#"{"error_code":40901,"message":"incompatible"}"#,
            "deletion conflicts with registry state; check the subject and version (HTTP 409, error 40901)",
        ),
    ] {
        let m = delete_registry(move |_| (status, body.into(), vec![])).await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
        let t = failed(&call(&c, "delete_schema", delete_latest()).await, body);
        assert_eq!(t, format!("cluster dev: schema registry: {expected}"));
        assert_delete_trace(&m, &["/subjects/orders/versions/2"]);
    }
}

/// Version 4 was registered between preflight and the soft DELETE. Version 3
/// was already soft-deleted, so only the purge receipt includes it.
async fn receipt_registry(purge: kaf_testkit::registry::Response) -> kaf_testkit::registry::Mock {
    delete_registry(move |target| match target {
        "/subjects/orders/versions/2" => (200, "2".into(), vec![]),
        "/subjects/orders" => (200, "[1,2,4]".into(), vec![]),
        _ => purge.clone(),
    })
    .await
}

#[tokio::test]
async fn subject_delete_reports_the_final_receipt_not_the_preview() {
    for (permanent, versions, summary, targets) in [
        (
            false,
            json!([1, 2, 4]),
            "deleted (soft) :.:orders versions 1, 2, 4",
            &["/subjects/orders"][..],
        ),
        (
            true,
            json!([1, 2, 3, 4]),
            "deleted permanently :.:orders versions 1, 2, 3, 4",
            &["/subjects/orders", "/subjects/orders?permanent=true"][..],
        ),
    ] {
        let m = receipt_registry((200, "[1,2,3,4]".into(), vec![])).await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
        let args = json!({"subject":":.:orders", "permanent":permanent, "dry_run":false});
        let r = call(&c, "delete_schema", args).await;
        assert_delete_trace(&m, targets);
        let data = ok(&r);
        assert_eq!(data["versions"], versions);
        assert_eq!(data["total"], versions.as_array().unwrap().len());
        assert_eq!(data["truncated"], false);
        assert_eq!(text(&r), summary);
    }
}

#[tokio::test]
async fn a_short_text_summary_does_not_truncate_a_receipt_that_fits() {
    let receipt: Vec<i32> = (1..=100_000).collect();
    let body = serde_json::to_string(&receipt).unwrap();
    let m = kaf_testkit::registry::serve_with(move |method, target, _, _| match (method, target) {
        ("GET", ORDER_HISTORY | ORDER_ACTIVE) | ("DELETE", "/subjects/orders") => {
            (200, body.clone(), vec![])
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let reply = call(
        &c,
        "delete_schema",
        json!({"subject":":.:orders", "dry_run":false}),
    )
    .await;
    assert_delete_trace(&m, &["/subjects/orders"]);
    let data = ok(&reply);
    assert_eq!(data["total"], receipt.len());
    assert_eq!(data["truncated"], false);
    assert_eq!(data["versions"].as_array().unwrap().len(), receipt.len());
    assert_eq!(data["versions"][99_999], 100_000);
    assert!(text(&reply).contains("and 99980 more (100000 in all)"));
}

/// A whole-subject purge can return more than 1 MiB of versions. Its
/// receipt must not become an error suggesting that the caller retry.
#[tokio::test]
async fn oversized_schema_previews_and_receipts_remain_successful_and_explicit() {
    let list = |last| serde_json::to_string(&(1..=last).rev().collect::<Vec<i32>>()).unwrap();
    let history = list(200_000);
    let active = list(199_999);
    // Version 200000 is already soft-deleted. Version 200001 arrives after preflight.
    let soft = serde_json::to_string(&(1..=199_999).chain([200_001]).collect::<Vec<_>>()).unwrap();
    let purged = list(200_001);
    let m = kaf_testkit::registry::serve_with(move |method, target, _, _| match (method, target) {
        ("GET", ORDER_HISTORY) => (200, history.clone(), vec![]),
        ("GET", ORDER_ACTIVE) => (200, active.clone(), vec![]),
        ("DELETE", "/subjects/orders") => (200, soft.clone(), vec![]),
        ("DELETE", "/subjects/orders?permanent=true") => (200, purged.clone(), vec![]),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let mut args = purge(None);
    args["dry_run"] = json!(true);
    let preview = call(&c, "delete_schema", args.clone()).await;
    assert_delete_trace(&m, &[]);
    args["version"] = json!("200000");
    let explicit = ok(&call(&c, "delete_schema", args).await);
    assert_eq!(explicit["versions"], json!([200000]));
    assert_eq!(explicit["truncated"], false);
    assert_eq!(explicit["total"], 1);
    let receipt = call(&c, "delete_schema", purge(None)).await;
    for (r, total, deleted) in [(preview, 200_000, false), (receipt, 200_001, true)] {
        let data = ok(&r);
        assert_eq!(data["deleted"], deleted);
        assert_eq!(data["dry_run"], !deleted);
        assert_eq!(data["permanent"], true);
        assert_eq!(data["truncated"], true);
        assert_eq!(data["total"], total);
        assert_eq!(data["versions"], json!((1..=20).collect::<Vec<i32>>()));
        assert!(serde_json::to_vec(&r).unwrap().len() < 2048);
        let t = text(&r);
        assert!(t.contains(&format!("({total} in all)")), "{t}");
        assert!(!t.contains("call again") && !t.contains("retry"), "{t}");
        if deleted {
            assert!(
                t.starts_with("deleted permanently") && t.ends_with("partial receipt"),
                "{t}"
            );
        } else {
            assert!(
                t.starts_with("would delete") && t.contains("explicit version number"),
                "{t}"
            );
        }
    }
    assert_eq!(m.recorded.count("GET", ORDER_HISTORY), 3);
    assert_eq!(m.recorded.count("GET", ORDER_ACTIVE), 3);
    assert_eq!(m.recorded.count("DELETE", "/subjects/orders"), 1);
    assert_eq!(
        m.recorded
            .count("DELETE", "/subjects/orders?permanent=true"),
        1
    );
    assert_eq!(first_lines(&m).len(), 8);
}

#[tokio::test]
async fn a_huge_soft_receipt_stays_bounded_in_the_failure() {
    let versions: Vec<i32> = (1..=100_000).collect();
    let body = serde_json::to_string(&versions).unwrap();
    let soft = std::sync::atomic::AtomicBool::new(false);
    let m = kaf_testkit::registry::serve_with(move |method, target, _, _| match (method, target) {
        ("GET", ORDER_ACTIVE) if soft.load(std::sync::atomic::Ordering::SeqCst) => (
            404,
            r#"{"error_code":40401,"message":"Subject not found"}"#.into(),
            vec![],
        ),
        ("GET", ORDER_HISTORY | ORDER_ACTIVE) => (200, body.clone(), vec![]),
        ("DELETE", "/subjects/orders") => {
            soft.store(true, std::sync::atomic::Ordering::SeqCst);
            (200, body.clone(), vec![])
        }
        ("DELETE", "/subjects/orders?permanent=true") => (403, ERR_403.into(), vec![]),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let t = failed(
        &call(&c, "delete_schema", purge(None)).await,
        "large receipt",
    );
    assert_delete_trace(&m, &["/subjects/orders", "/subjects/orders?permanent=true"]);
    assert!(t.len() < 2_000, "{} bytes", t.len());
    assert!(
        t.contains("and 99980 more (100000 in all) was confirmed earlier in this call"),
        "{t}"
    );
    assert!(
        t.contains("delete_schema (permanent=true, dry_run=true) with no version")
            && t.contains("partial"),
        "{t}"
    );
    assert!(
        t.contains("explicit version numbers") && t.contains("never \"latest\""),
        "{t}"
    );
    // The failed purge still has all 100,000 versions, not just the 20 shown.
    let mut args = purge(None);
    args["dry_run"] = json!(true);
    let preview = ok(&call(&c, "delete_schema", args).await);
    assert_eq!(preview["truncated"], false);
    assert_eq!(preview["deleted"], false);
    assert_eq!(preview["versions"], json!(versions));
    assert_eq!(m.recorded.count("GET", ORDER_HISTORY), 2);
    assert_eq!(m.recorded.count("GET", ORDER_ACTIVE), 2);
    assert_eq!(first_lines(&m).len(), 6);
}

/// A permanent delete soft-deletes first. Any failure of the later step
/// reports what already happened and never suggests repeating "latest",
/// which would now select an older version.
#[tokio::test]
async fn permanent_delete_failures_report_the_completed_soft_step() {
    use kaf_testkit::registry::drop_reply;
    for (why, reply) in [
        ("403", (403, ERR_403.into(), vec![])),
        ("408", (408, ERR_408.into(), vec![])),
        ("503", (503, ERR_503.into(), vec![])),
        ("lost reply", drop_reply()),
    ] {
        for (args, soft, soft_target) in [
            (purge(Some("latest")), "2", "/subjects/orders/versions/2"),
            (purge(None), "1, 2, 4", "/subjects/orders"),
        ] {
            let m = receipt_registry(reply.clone()).await;
            let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
            let t = failed(&call(&c, "delete_schema", args).await, why);
            let progress = format!(
                "soft delete of :.:orders versions {soft} was confirmed earlier in this call"
            );
            assert!(t.contains(&progress), "{why}: {t}");
            if reply.0 == 403 {
                assert!(!t.contains("may already have been applied"), "{why}: {t}");
                assert!(t.contains("lack permission; ask the user"), "{why}: {t}");
                assert!(t.contains("explicit version numbers"), "{why}: {t}");
                assert!(t.contains("never \"latest\""), "{why}: {t}");
            } else {
                assert_uncertain_delete(&t, why);
            }
            assert_delete_trace(&m, &[soft_target, &format!("{soft_target}?permanent=true")]);
        }
    }
    // A failed soft step reports no progress and sends no permanent DELETE.
    for (args, soft_target) in [
        (purge(Some("latest")), "/subjects/orders/versions/2"),
        (purge(None), "/subjects/orders"),
    ] {
        let m = delete_registry(|_| (408, ERR_408.into(), vec![])).await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
        let t = failed(&call(&c, "delete_schema", args).await, "soft step");
        assert_uncertain_delete(&t, "soft step");
        assert!(!t.contains("was confirmed earlier in this call"), "{t}");
        assert_delete_trace(&m, &[soft_target]);
    }
}

/// The registry applies the DELETE but never answers: its own request timeout
/// (10 s, shorter than the 30 s tool deadline) ends the call, and the caller
/// still gets the explicit-version warning. Takes about ten real seconds.
#[tokio::test]
async fn stalled_delete_reply_warns_before_the_tool_deadline() {
    let m = delete_registry(|_| kaf_testkit::registry::stall_reply()).await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let started = std::time::Instant::now();
    let t = failed(&call(&c, "delete_schema", delete_latest()).await, "stall");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(25),
        "{:?}",
        started.elapsed()
    );
    assert_uncertain_delete(&t, "stall");
    assert!(!t.contains("did not finish within"), "{t}");
    assert_delete_trace(&m, &["/subjects/orders/versions/2"]);
}

/// The same MCP session can inspect an ID while a deletion is in flight.
/// Cancellation must invalidate the numbered cache and the pending list,
/// even if the registry has applied the delete but never sent a response.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_schema_deletion_drops_stale_inspection_results() {
    use kaf_testkit::registry::{response_gate, serve_with};
    use rmcp::model::{ClientRequest, Request};
    use std::sync::atomic::{AtomicBool, Ordering};

    const V2: &str = "/subjects/:.billing:orders/versions/2";
    const LIST: &str = "/contexts/.billing/schemas/ids/7/versions";
    let (list, hold_list) = response_gate();
    let (delete, hold_delete) = response_gate();
    let deleted = AtomicBool::new(false);
    let server = serve_with(move |method, path, _, _| {
        let gone = deleted.load(Ordering::Acquire);
        let (status, reply) = match (method, path) {
            ("GET", "/contexts/.billing/schemas/ids/7") => (200, json!({"schema":"\"int\""})),
            ("GET", LIST) if hold_list() => {
                (200, json!([{"subject":":.billing:orders","version":2}]))
            }
            ("GET", LIST) => (200, json!([])),
            ("GET", "/subjects/:.billing:orders/versions?deleted=true") => (200, json!([1, 2])),
            ("GET", "/subjects/:.billing:orders/versions") if gone => (200, json!([1])),
            ("GET", "/subjects/:.billing:orders/versions") => (200, json!([1, 2])),
            ("GET", V2) if gone => (404, json!({"error_code":40402,"message":"missing"})),
            ("GET", V2) => (
                200,
                json!({"subject":":.billing:orders","version":2,"id":7,"schema":"\"int\""}),
            ),
            ("DELETE", V2) => {
                deleted.store(true, Ordering::Release);
                hold_delete();
                (200, json!(2))
            }
            ("DELETE", "/subjects/:.billing:orders/versions/1") => {
                (403, json!({"error_code":40301,"message":"denied"}))
            }
            _ => (400, json!({})),
        };
        (status, reply.to_string(), vec![])
    })
    .await;
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("audit.jsonl");
    let c = connect_server(
        KafServer::new(
            &Config::parse(&billing_cfg(&server.url)).unwrap(),
            &Selection::default(),
            Options {
                tier: Some(Tier::Admin),
                audit_log: Some(log.clone()),
            },
        )
        .unwrap(),
    )
    .await;
    let v2 = json!({"subject":"orders", "version":"2"});
    let warm = call(&c, "get_schema", v2.clone()).await;
    assert_ne!(warm.is_error, Some(true), "{}", text(&warm));
    let (stale, missing) = tokio::join!(call(&c, "get_schema", json!({"id":7})), async {
        list.started().await;
        let args = json!({"subject":"orders","version":"latest","dry_run":false});
        let params = CallToolRequestParams::new("delete_schema")
            .with_arguments(args.as_object().unwrap().clone());
        let request = c
            .send_cancellable_request(
                ClientRequest::CallToolRequest(Request::new(params)),
                Default::default(),
            )
            .await
            .unwrap();
        delete.started().await;
        request.cancel(None).await.unwrap();
        // Sending the notification does not wait for the handler to stop.
        // Wait for the server to record cancellation, not for get_schema
        // to fail: its active list could itself revoke the warm version.
        let entry = tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let bytes = std::fs::read(&log).unwrap();
                if bytes.ends_with(b"\n") {
                    break serde_json::from_slice::<Value>(&bytes).unwrap();
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the server did not finish cancelling the delete");
        assert_eq!(entry["tool"], "delete_schema");
        assert_eq!(entry["error"]["message"], "cancelled by the client");
        let missing = call(&c, "get_schema", v2).await;
        list.release();
        missing
    });
    assert_eq!(stale.is_error, Some(true));
    assert!(
        text(&stale).contains("subjects may have changed"),
        "{}",
        text(&stale)
    );
    assert_eq!(missing.is_error, Some(true));
    assert!(
        text(&missing).contains("no such version"),
        "{}",
        text(&missing)
    );
    assert_eq!(server.recorded.count("GET", V2), 2);
    assert_eq!(server.recorded.count("DELETE", V2), 1);
    delete.release();
    // The queued request observes the final invalidation. Its refusal does
    // not change ownership, and neither stale read could have waited on it.
    let denied = call(
        &c,
        "delete_schema",
        json!({"subject":"orders","version":"1","dry_run":false}),
    )
    .await;
    assert_eq!(denied.is_error, Some(true), "{}", text(&denied));
    assert!(text(&denied).contains("403"), "{}", text(&denied));
    assert_eq!(
        server
            .recorded
            .count("DELETE", "/subjects/:.billing:orders/versions/1"),
        1
    );
    let fresh = call(&c, "get_schema", json!({"id":7})).await;
    assert_eq!(ok(&fresh).get("used_by"), Some(&json!([])));
    assert_eq!(server.recorded.count("GET", LIST), 2);
}

/// get_schema gives recovery advice only for the code that denotes the
/// missing resource of the route that was called.
#[tokio::test]
async fn get_schema_hints_match_the_route_and_registry_code() {
    use kaf_testkit::registry::{route, serve};
    const ID: &str = "no such schema ID; call list_schemas to see the subjects";
    const SUBJECT: &str = "no such subject; call list_schemas to see the subjects";
    const VERSION: &str = "no such version; call get_schema without a version for the latest";
    const LOCAL: &str = "/contexts/.billing/schemas/ids/7";
    const DEFAULT: &str = "/schemas/ids/7";
    const VERSIONS: &str = "/subjects/orders/versions";
    for (path, args, hints) in [
        (LOCAL, json!({"id": 7}), [None, None, Some(ID), None]),
        (
            "/subjects/orders/versions/latest",
            json!({"subject": ":.:orders"}),
            [Some(SUBJECT), None, None, None],
        ),
        (
            "/subjects/orders/versions/3",
            json!({"subject": ":.:orders", "version": "3"}),
            [Some(SUBJECT), Some(VERSION), None, None],
        ),
    ] {
        let codes = [Some(40401), Some(40402), Some(40403), None];
        for (code, want) in codes.into_iter().zip(hints) {
            let reply = match code {
                Some(c) => json!({"error_code":c,"message":"missing"}).to_string(),
                None => "<html>proxy</html>".into(),
            };
            let mut routes = vec![route("GET", path, 404, &reply)];
            if path != LOCAL {
                routes.push(route("GET", VERSIONS, 200, "[1,2]"));
            } else if code == Some(40403) {
                routes.push(route("GET", DEFAULT, 404, &reply));
            }
            let mut expected: Vec<_> = routes
                .iter()
                .map(|r| format!("GET {} HTTP/1.1", r.path))
                .collect();
            let m = serve(routes).await;
            let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Read).await;
            let r = call(&c, "get_schema", args.clone()).await;
            let t = text(&r);
            let why = format!("{path} {code:?}: {t}");
            let mut actual = first_lines(&m);
            if path != LOCAL {
                // The versions list and version detail are fetched concurrently.
                expected.sort();
                actual.sort();
            }
            assert_eq!(actual, expected, "{why}");
            assert_eq!(r.is_error, Some(true), "{why}");
            match want {
                Some(advice) => assert!(t.contains(&format!("hint: {advice}")), "{why}"),
                None => {
                    assert!(!t.contains("hint:"), "{why}");
                    // Neither the full advice nor the bare diagnosis may appear.
                    for advice in [ID, SUBJECT, VERSION, "list_schemas"] {
                        assert!(!t.contains(advice), "{why}");
                    }
                    for diagnosis in ["no such schema ID", "no such subject", "no such version"] {
                        assert!(!t.contains(diagnosis), "{why}");
                    }
                }
            }
        }
    }
}

/// list_schemas validates its context argument before any registry request,
/// and an omitted context differs from an explicit default.
#[tokio::test]
async fn list_schemas_rejects_malformed_contexts_without_requests() {
    use kaf_testkit::registry::serve_with;
    let m = serve_with(|_, _, _, _| (200, "[]".into(), vec![])).await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Read).await;
    for bad in [
        "",
        " ",
        " .billing",
        ".billing ",
        ":.billing:x",
        ":..:",
        "..x",
        ".a\tb",
    ] {
        let r = call(&c, "list_schemas", json!({"context": bad})).await;
        assert_eq!(r.is_error, Some(true), "{bad:?}: {}", text(&r));
        assert!(
            text(&r).contains("invalid schema context"),
            "{bad:?}: {}",
            text(&r)
        );
    }
    assert!(first_lines(&m).is_empty(), "{:?}", first_lines(&m));
    ok(&call(&c, "list_schemas", json!({})).await);
    ok(&call(&c, "list_schemas", json!({"context": "."})).await);
    let lines = first_lines(&m);
    assert!(
        lines[0].starts_with("GET /contexts/.billing/subjects"),
        "{lines:?}"
    );
    assert!(lines[1].starts_with("GET /subjects"), "{lines:?}");
}

#[tokio::test]
async fn schema_tools_redact_contracts_and_do_not_guess_a_registered_version() {
    use kaf_testkit::registry::{route, serve};
    let body = json!({"subject":"s","id":7,"version":1,"schema":"\"string\"",
        "metadata":{"properties":{"key":"private-token","owner":"orders"},"sensitive":["key"]},
        "ruleSet":{"domainRules":[{"type":"ENCRYPT","params":{"key":"private-rule"}}]}})
    .to_string();
    let mut lookup = route("POST", "/subjects/s", 200, &body);
    lookup.responses.push_front((
        404,
        r#"{"error_code":40403,"message":"Schema not found"}"#.into(),
        vec![],
    ));
    let m = serve(vec![
        route("GET", "/schemas/ids/7", 200, &body),
        route(
            "GET",
            "/schemas/ids/7/versions",
            200,
            r#"[{"subject":"s","version":1}]"#,
        ),
        route("GET", "/subjects/s/versions", 200, "[1]"),
        route("GET", "/subjects/s/versions/latest", 200, &body),
        lookup,
        route("POST", "/subjects/s/versions", 200, r#"{"id":8}"#),
    ])
    .await;
    let sel = Selection {
        brokers: Some(vec!["127.0.0.1:1".into()]),
        schema_registry: Some(m.url.clone()),
        ..Default::default()
    };
    let c = connect("", sel, Tier::Admin).await;
    for query in [json!({"id":7}), json!({"subject":"s"})] {
        let result = call(&c, "get_schema", query).await;
        let info = ok(&result);
        assert_eq!(info["metadata"]["properties"]["owner"], "orders");
        assert_eq!(info["metadata"]["properties"]["key"], "<redacted>");
        assert_eq!(info["rule_set"]["domainRules"][0]["type"], "ENCRYPT");
        assert!(!format!("{result:?}").contains("private-"));
    }
    let out = ok(&call(
        &c,
        "register_schema",
        json!({"subject":"s","schema":"\"string\"","dry_run":false}),
    )
    .await);
    assert_eq!(out["id"], 8);
    assert_eq!(out["registered"], true);
    assert!(out["version"].is_null());
    assert_eq!(
        m.recorded
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.starts_with("POST /subjects/s "))
            .count(),
        2
    );
}

/// With a named configured context, bare names mean that context on
/// input, so default-context subjects must come out as `:.:name` (list, get,
/// delete dry run, used_by) and feeding them back must hit the default context.
#[tokio::test]
async fn default_context_subjects_round_trip_under_a_named_context() {
    use kaf_testkit::registry::{route, serve};
    let info = json!({"subject":"orders","id":7,"version":1,"schema":"\"string\"",
        "references":[{"name":"dep.proto","subject":"dep","version":1}]})
    .to_string();
    let m = serve(vec![
        route("POST", "/subjects/orders", 200, &info),
        route(
            "POST",
            "/compatibility/subjects/orders/versions/latest",
            200,
            r#"{"is_compatible":true}"#,
        ),
        route(
            "GET",
            "/config/orders",
            200,
            r#"{"compatibilityLevel":"BACKWARD"}"#,
        ),
        route("GET", "/subjects", 200, r#"["orders",":.billing:orders"]"#),
        route("GET", "/subjects/orders/versions/latest", 200, &info),
        route("GET", "/subjects/orders/versions", 200, "[1]"),
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7",
            404,
            r#"{"error_code":40403,"message":"Schema not found"}"#,
        ),
        route("GET", "/schemas/ids/7", 200, &info),
        route(
            "GET",
            "/schemas/ids/7/versions",
            200,
            r#"[{"subject":"orders","version":1}]"#,
        ),
    ])
    .await;
    let cfg = format!(
        "current-cluster: dev\nclusters:\n  - name: dev\n    brokers: ['127.0.0.1:1']\n    schema-registry-url: '{}'\n    schema-registry:\n      context: .billing\n",
        m.url
    );
    let c = connect(&cfg, Selection::default(), Tier::Admin).await;
    let listed = ok(&call(&c, "list_schemas", json!({"context": "."})).await);
    let name = listed["subjects"][0]["subject"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(name, ":.:orders", "{listed}");
    for filter in [":.:orders", ":.:ord*", "orders", "ord*"] {
        let l = ok(&call(
            &c,
            "list_schemas",
            json!({"context": ".", "filter": filter}),
        )
        .await);
        assert_eq!(l["subjects"][0]["subject"], ":.:orders", "{filter}: {l}");
    }
    let got = ok(&call(&c, "get_schema", json!({"subject": name})).await);
    assert_eq!(got["subject"], ":.:orders");
    // References are relative to the owner's context: emitted explicitly too.
    assert_eq!(got["references"][0]["subject"], ":.:dep", "{got}");
    let chk = ok(&call(
        &c,
        "check_compatibility",
        json!({"subject": ":.:orders", "schema": "\"string\""}),
    )
    .await);
    assert_eq!(chk["subject"], ":.:orders", "{chk}");
    let reg = ok(&call(
        &c,
        "register_schema",
        json!({"subject": ":.:orders", "schema": got["schema"], "references": got["references"], "dry_run": true}),
    )
    .await);
    assert_eq!(reg["subject"], ":.:orders", "{reg}");
    let missing = call(
        &c,
        "delete_schema",
        json!({"subject": ":.:orders", "version": "9", "dry_run": true}),
    )
    .await;
    assert_eq!(missing.is_error, Some(true));
    assert!(text(&missing).contains(":.:orders"), "{}", text(&missing));
    let by_id = ok(&call(&c, "get_schema", json!({"id": 7})).await);
    assert_eq!(by_id["used_by"][0]["subject"], ":.:orders", "{by_id}");
    assert_eq!(by_id["references"][0]["subject"], ":.:dep", "{by_id}");
    let del = ok(&call(
        &c,
        "delete_schema",
        json!({"subject": name, "dry_run": true}),
    )
    .await);
    assert_eq!(del["subject"], ":.:orders");
    assert_eq!(del["deleted"], false);
    let reqs = m.recorded.requests.lock().unwrap().join("\n");
    assert!(!reqs.contains("billing:orders"), "{reqs}");
    assert!(!reqs.contains("DELETE"), "{reqs}");
}

/// Broker, registry and cleanup guard of the live tests, or the common skip
/// diagnostic (CI detects skips by it).
fn live_registry() -> Option<(String, String, kaf_testkit::Cleanup)> {
    let var = |k| std::env::var(k).ok().filter(|v| !v.is_empty());
    let (Some(brokers), Some(registry)) =
        (var("KAF_TEST_BROKERS"), var("KAF_TEST_SCHEMA_REGISTRY"))
    else {
        eprintln!("skipped: set KAF_TEST_BROKERS and KAF_TEST_SCHEMA_REGISTRY");
        return None;
    };
    let guard = kaf_testkit::Cleanup::new(&brokers).with_registry(&registry);
    Some((brokers, registry, guard))
}

fn billing_cfg(url: &str) -> String {
    format!(
        "current-cluster: dev\nclusters:\n  - name: dev\n    brokers: ['127.0.0.1:1']\n    schema-registry-url: '{url}'\n    schema-registry:\n      context: .billing\n"
    )
}

fn requests(m: &kaf_testkit::registry::Mock) -> String {
    m.recorded.requests.lock().unwrap().join("\n")
}

/// A real (non dry-run) registration, and its output reused as input.
#[tokio::test]
async fn registered_default_subject_is_reusable_under_a_named_context() {
    use kaf_testkit::registry::{route, serve};
    let info = json!({"subject":"orders","id":8,"version":2,"schema":"\"string\""}).to_string();
    let mut lookup = route("POST", "/subjects/orders", 200, &info);
    lookup.responses.push_front((
        404,
        r#"{"error_code":40403,"message":"Schema not found"}"#.into(),
        vec![],
    ));
    let m = serve(vec![
        lookup,
        route("POST", "/subjects/orders/versions", 200, r#"{"id":8}"#),
        route(
            "POST",
            "/compatibility/subjects/orders/versions/latest",
            200,
            r#"{"is_compatible":true}"#,
        ),
        route(
            "GET",
            "/config/orders",
            200,
            r#"{"compatibilityLevel":"BACKWARD"}"#,
        ),
        route("GET", "/subjects/orders/versions/latest", 200, &info),
        route("GET", "/subjects/orders/versions", 200, "[1,2]"),
    ])
    .await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let reg = ok(&call(
        &c,
        "register_schema",
        json!({"subject": ":.:orders", "schema": "\"string\"", "dry_run": false}),
    )
    .await);
    assert_eq!(reg["subject"], ":.:orders", "{reg}");
    assert_eq!(reg["registered"], true);
    let next = reg["subject"].as_str().unwrap().to_string();
    let chk = ok(&call(
        &c,
        "check_compatibility",
        json!({"subject": next, "schema": "\"string\""}),
    )
    .await);
    assert_eq!(chk["subject"], ":.:orders", "{chk}");
    let next = chk["subject"].as_str().unwrap().to_string();
    let got = ok(&call(&c, "get_schema", json!({"subject": next})).await);
    assert_eq!(got["subject"], ":.:orders");
    let del = ok(&call(
        &c,
        "delete_schema",
        json!({"subject": next, "dry_run": true}),
    )
    .await);
    assert_eq!(del["subject"], ":.:orders");
    let reqs = requests(&m);
    assert!(!reqs.contains("billing"), "{reqs}");
    assert!(!reqs.contains("DELETE"), "{reqs}");
}

/// Delete errors name the explicit default subject (missing and already
/// soft-deleted versions).
#[tokio::test]
async fn delete_errors_name_the_default_subject_under_a_named_context() {
    use kaf_testkit::registry::{route, serve};
    let mut versions = route("GET", "/subjects/orders/versions", 200, "[1]");
    // Active versions: none (everything soft-deleted already).
    versions.responses.push_back((200, "[]".into(), vec![]));
    let m = serve(vec![versions]).await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let soft = call(
        &c,
        "delete_schema",
        json!({"subject": ":.:orders", "version": "1", "dry_run": true}),
    )
    .await;
    assert_eq!(soft.is_error, Some(true));
    assert!(text(&soft).contains(":.:orders@1"), "{}", text(&soft));
    let missing = call(
        &c,
        "delete_schema",
        json!({"subject": ":.:orders", "version": "9", "dry_run": true}),
    )
    .await;
    assert!(
        text(&missing).contains("subject :.:orders has no version 9"),
        "{}",
        text(&missing)
    );
}

/// References of an explicitly selected other-context owner keep that
/// owner's context, and reusing them never selects the configured namesake.
#[tokio::test]
async fn references_of_another_context_owner_round_trip() {
    use kaf_testkit::registry::serve_with;
    let owner = json!({"subject":":.other:orders","id":3,"version":1,"schema":"\"string\"",
        "references":[{"name":"d.proto","subject":"dep","version":1}]})
    .to_string();
    let dep = json!({"subject":":.other:dep","id":4,"version":1,"schema":"\"string\""}).to_string();
    let m = serve_with(move |method, target, _, _| {
        let path = target.replace("%3A", ":");
        let path = path.split('?').next().unwrap_or_default();
        match (method, path) {
            ("GET", "/subjects/:.other:orders/versions/latest") => (200, owner.clone(), vec![]),
            ("GET", "/subjects/:.other:dep/versions/latest") => (200, dep.clone(), vec![]),
            ("GET", p) if p.ends_with("/versions") => (200, "[1]".into(), vec![]),
            _ => (
                404,
                r#"{"error_code":40401,"message":"Subject not found"}"#.into(),
                vec![],
            ),
        }
    })
    .await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let got = ok(&call(&c, "get_schema", json!({"subject": ":.other:orders"})).await);
    let reference = got["references"][0]["subject"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(reference, ":.other:dep", "{got}");
    let dep = ok(&call(&c, "get_schema", json!({"subject": reference})).await);
    assert_eq!(dep["subject"], ":.other:dep", "{dep}");
    let reqs = requests(&m).replace("%3A", ":");
    assert!(!reqs.contains(":.billing:"), "{reqs}");
}

/// A pinned version that is missing must not suggest registering it; only the
/// latest-version check of a new subject does.
#[tokio::test]
async fn pinned_compatibility_miss_does_not_recommend_registration() {
    use kaf_testkit::registry::serve_with;
    let m = serve_with(|_, _, _, _| {
        (
            404,
            r#"{"error_code":40401,"message":"Subject 'orders' not found."}"#.into(),
            vec![],
        )
    })
    .await;
    let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
    let pinned = call(
        &c,
        "check_compatibility",
        json!({"subject": ":.:orders", "schema": "\"string\"", "version": "3"}),
    )
    .await;
    assert_eq!(pinned.is_error, Some(true));
    assert!(text(&pinned).contains("not found"), "{}", text(&pinned));
    assert!(
        !text(&pinned).contains("register_schema"),
        "{}",
        text(&pinned)
    );
    let latest = call(
        &c,
        "check_compatibility",
        json!({"subject": ":.:orders", "schema": "\"string\""}),
    )
    .await;
    assert!(
        text(&latest).contains("register_schema creates it"),
        "{}",
        text(&latest)
    );
    let reqs = requests(&m).replace("%3A", ":");
    assert!(
        reqs.contains("POST /compatibility/subjects/orders/versions/3"),
        "{reqs}"
    );
}

/// A default-context reference of a named owner keeps its explicit qualifier,
/// and the returned array is a valid input: the POST body is unchanged.
#[tokio::test]
async fn explicit_default_reference_round_trips_into_check_compatibility() {
    use kaf_testkit::registry::serve_with;
    let owner = json!({"subject":":.billing:orders","id":3,"version":1,"schema":"\"string\"",
        "references":[{"name":"d.proto","subject":":.:dep","version":1}]})
    .to_string();
    let m = serve_with(move |method, target, _, _| {
        let path = target.replace("%3A", ":");
        let path = path.split('?').next().unwrap_or_default().to_string();
        match method {
            "GET" if path == "/subjects/:.billing:orders/versions/latest" => {
                (200, owner.clone(), vec![])
            }
            "GET" if path.starts_with("/subjects/") && path.ends_with("/versions") => {
                (200, "[1]".into(), vec![])
            }
            "GET" if path.starts_with("/config/") => {
                (200, r#"{"compatibilityLevel":"BACKWARD"}"#.into(), vec![])
            }
            "POST" if path.starts_with("/compatibility/") => {
                (200, r#"{"is_compatible":true}"#.into(), vec![])
            }
            _ => (
                404,
                r#"{"error_code":40401,"message":"Subject not found"}"#.into(),
                vec![],
            ),
        }
    })
    .await;
    // Configured context is the default one; the owner is named.
    let cfg = format!(
        "current-cluster: dev\nclusters:\n  - name: dev\n    brokers: ['127.0.0.1:1']\n    schema-registry-url: '{}'\n",
        m.url
    );
    let c = connect(&cfg, Selection::default(), Tier::Admin).await;
    let got = ok(&call(&c, "get_schema", json!({"subject": ":.billing:orders"})).await);
    assert_eq!(got["references"][0]["subject"], ":.:dep", "{got}");
    let chk = ok(&call(
        &c,
        "check_compatibility",
        json!({"subject": ":.billing:orders", "schema": "\"string\"",
               "references": got["references"].clone()}),
    )
    .await);
    assert_eq!(chk["compatible"], true, "{chk}");
    // Exactly one POST, to the named owner, carrying the original bindings.
    let posts: Vec<String> = m
        .recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.starts_with("POST "))
        .cloned()
        .collect();
    assert_eq!(posts.len(), 1, "{posts:?}");
    let line = posts[0].lines().next().unwrap().replace("%3A", ":");
    assert!(
        line.starts_with("POST /compatibility/subjects/:.billing:orders/versions/latest"),
        "{line}"
    );
    let body = posts[0].split("\r\n\r\n").nth(1).unwrap();
    let sent: Value = serde_json::from_str(body).unwrap();
    assert_eq!(
        sent["references"],
        json!([{"name":"d.proto","subject":":.:dep","version":1}]),
        "{body}"
    );
}

/// When the active-versions read fails for anything but a missing
/// subject, a permanent delete must not send DELETE.
#[tokio::test]
async fn permanent_delete_needs_a_trustworthy_active_versions_read() {
    use kaf_testkit::registry::serve_with;
    for (status, body) in [
        (404, r#"{"error_code":40402,"message":"Version not found"}"#),
        (404, "not found"),
    ] {
        // Every deleted-inclusive read succeeds; only the active read fails.
        let m = serve_with(move |method, target, _, _| match (method, target) {
            ("GET", t)
                if t.starts_with("/subjects/orders/versions") && t.contains("deleted=true") =>
            {
                (200, "[1]".into(), vec![])
            }
            ("GET", t) if t.starts_with("/subjects/orders/versions") => {
                (status, body.into(), vec![])
            }
            _ => (500, "unexpected".into(), vec![]),
        })
        .await;
        let c = connect(&billing_cfg(&m.url), Selection::default(), Tier::Admin).await;
        for args in [
            json!({"subject": ":.:orders", "permanent": true, "dry_run": false}),
            json!({"subject": ":.:orders", "version": "1", "permanent": true, "dry_run": false}),
        ] {
            let r = call(&c, "delete_schema", args).await;
            assert_eq!(r.is_error, Some(true), "{status} {body}: {}", text(&r));
        }
        // Both invocations reached the active read, after the inclusive one.
        let gets: Vec<String> = requests(&m)
            .lines()
            .filter(|l| l.starts_with("GET /subjects/orders/versions"))
            .map(str::to_string)
            .collect();
        assert_eq!(gets.len(), 4, "{gets:?}");
        assert_eq!(
            gets.iter().filter(|l| l.contains("deleted=true")).count(),
            2
        );
        assert!(
            !requests(&m).contains("DELETE"),
            "{status} {body}: {}",
            requests(&m)
        );
    }
}

/// A framed key and value, read by consume and get_record under a named
/// profile: the default-context fallback subjects stay `:.:` and route back to
/// the default context in get_schema.
#[tokio::test]
async fn record_schema_subjects_round_trip_under_a_named_context_live() {
    let Some((brokers, registry, guard)) = live_registry() else {
        return;
    };
    let topic = guard.topic(kaf_testkit::unique("mcp-it-ctx"));
    let (ksub, vsub) = (
        guard.subject(format!("{topic}-key")),
        guard.subject(format!("{topic}-value")),
    );
    // A real profile context might already own the same numeric IDs and
    // must not suppress the fallback this test exercises.
    let cfg = format!(
        "current-cluster: dev\nclusters:\n  - name: dev\n    brokers: ['{brokers}']\n    schema-registry-url: '{registry}'\n    schema-registry:\n      context: .{topic}\n"
    );
    let c = connect(&cfg, Selection::default(), Tier::Admin).await;
    let ns = format!("mcp.ctx{}", kaf_testkit::now_nanos());
    let rec = |name: &str| {
        format!(
            r#"{{"type":"record","name":"{name}","namespace":"{ns}","fields":[{{"name":"id","type":"long"}}]}}"#
        )
    };
    let mut ids = Vec::new();
    for (sub, name) in [(&ksub, "K"), (&vsub, "V")] {
        let r = ok(&call(
            &c,
            "register_schema",
            json!({"subject": format!(":.:{sub}"), "schema": rec(name)}),
        )
        .await);
        assert_eq!(r["subject"], format!(":.:{sub}").as_str());
        ids.push(r["id"].as_i64().unwrap());
    }
    ok(&call(&c, "create_topic", json!({"name": topic, "partitions": 1})).await);
    let p = ok(&call(
        &c,
        "produce",
        json!({"topic": topic, "key_schema": format!("id:{}", ids[0]),
               "schema": format!("id:{}", ids[1]),
               "records": [{"key": "{\"id\": 1}", "value": "{\"id\": 2}"}]}),
    )
    .await);
    let offset = p["results"][0]["offset"].as_i64().unwrap();
    let consumed = ok(&call(&c, "consume", json!({"topic": topic})).await);
    let got = ok(&call(
        &c,
        "get_record",
        json!({"topic": topic, "partition": 0, "offset": offset}),
    )
    .await);
    for rec in [&consumed["records"][0], &got["record"]] {
        for (field, sub, id) in [
            ("key_schema", &ksub, ids[0]),
            ("value_schema", &vsub, ids[1]),
        ] {
            let shown = rec[field]["subject"].as_str().unwrap_or_default();
            assert_eq!(shown, format!(":.:{sub}"), "{field}: {rec}");
            let s = ok(&call(&c, "get_schema", json!({"subject": shown})).await);
            assert_eq!(s["subject"], format!(":.:{sub}").as_str());
            assert_eq!(s["id"], id);
        }
    }
}

#[tokio::test]
async fn schema_tools_and_decoding_against_registry() {
    // Deletes the topic and subjects when the test ends, also on failure.
    let Some((brokers, registry, guard)) = live_registry() else {
        return;
    };
    let sel = Selection {
        brokers: Some(vec![brokers]),
        schema_registry: Some(registry),
        ..Default::default()
    };
    let c = connect("", sel, Tier::Admin).await;
    let tools = c.list_all_tools().await.unwrap();
    assert!(names(&tools).contains("register_schema") && names(&tools).contains("delete_schema"));

    let topic = guard.topic(kaf_testkit::unique("mcp-it-sr"));
    let subject = format!("{topic}-value");
    // Unique per run: identical schemas share one registry ID across subjects.
    let ns = format!("mcp.it{}", std::process::id());
    let schema = |extra: &str| {
        format!(
            r#"{{"type":"record","name":"Order","namespace":"{ns}","fields":[{{"name":"id","type":"long"}},{{"name":"amount","type":"double"}}{extra}]}}"#
        )
    };
    let v1 = schema("");
    let v2_bad = schema(r#",{"name":"note","type":"string"}"#);
    let v2_ok = schema(r#",{"name":"note","type":"string","default":""}"#);

    // Registering: dry run first, then for real, then again (idempotent).
    let s = ok(&call(
        &c,
        "register_schema",
        json!({"subject": subject, "schema": v1, "dry_run": true}),
    )
    .await);
    assert_eq!(
        (s["registered"].clone(), s["already_registered"].clone()),
        (json!(false), json!(false))
    );
    assert!(s["id"].is_null());
    let s = ok(&call(
        &c,
        "register_schema",
        json!({"subject": subject, "schema": v1}),
    )
    .await);
    assert_eq!(s["registered"], true);
    assert_eq!(s["version"], 1);
    let id = s["id"].as_i64().unwrap();
    let s = ok(&call(
        &c,
        "register_schema",
        json!({"subject": subject, "schema": v1}),
    )
    .await);
    assert_eq!(
        (s["already_registered"].clone(), s["registered"].clone()),
        (json!(true), json!(false))
    );
    assert_eq!(s["id"], id);
    let r = call(
        &c,
        "register_schema",
        json!({"subject": subject, "schema": "{not json"}),
    )
    .await;
    assert_eq!(r.is_error, Some(true), "{}", text(&r));

    // Listing and reading.
    let s = ok(&call(&c, "list_schemas", json!({"filter": subject})).await);
    assert_eq!(s["total"], 1);
    assert_eq!(s["subjects"][0]["subject"], subject.as_str());
    assert_eq!(s["subjects"][0]["schema_type"], "avro");
    assert_eq!(s["subjects"][0]["latest_version"], 1);
    let s = ok(&call(&c, "get_schema", json!({"subject": subject})).await);
    assert_eq!(s["id"], id);
    assert!(s["schema"].as_str().unwrap().contains("Order"));
    assert_eq!(s["versions"], json!([1]));
    let s = ok(&call(&c, "get_schema", json!({"id": id})).await);
    assert_eq!(s["used_by"][0]["subject"], subject.as_str());
    let r = call(&c, "get_schema", json!({"subject": subject, "version": 9})).await;
    assert_eq!(r.is_error, Some(true), "version must be a string");
    let r = call(
        &c,
        "get_schema",
        json!({"subject": subject, "version": "9"}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("hint:"), "{}", text(&r));
    let r = call(&c, "get_schema", json!({"subject": "mcp-no-such-subject"})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("list_schemas"), "{}", text(&r));
    let r = call(&c, "get_schema", json!({})).await;
    assert_eq!(r.is_error, Some(true));

    // Compatibility.
    let s = ok(&call(
        &c,
        "check_compatibility",
        json!({"subject": subject, "schema": v2_bad}),
    )
    .await);
    assert_eq!(s["compatible"], false, "{s}");
    let s = ok(&call(
        &c,
        "check_compatibility",
        json!({"subject": subject, "schema": v2_ok}),
    )
    .await);
    assert_eq!(s["compatible"], true, "{s}");
    let s = ok(&call(
        &c,
        "register_schema",
        json!({"subject": subject, "schema": v2_bad, "dry_run": true}),
    )
    .await);
    assert_eq!(s["compatible"], false);
    let r = call(
        &c,
        "register_schema",
        json!({"subject": subject, "schema": v2_bad}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("check_compatibility"), "{}", text(&r));

    // Produce with the schema, consume and get_record decode it.
    ok(&call(&c, "create_topic", json!({"name": topic, "partitions": 1})).await);
    let s = ok(&call(
        &c,
        "produce",
        json!({"topic": topic, "schema": "auto", "records": [
            {"key": "k", "value": "{\"id\": 7, \"amount\": 2.5}"}
        ]}),
    )
    .await);
    let offset = s["results"][0]["offset"].as_i64().unwrap();
    let r = call(
        &c,
        "produce",
        json!({"topic": topic, "schema": subject, "records": [
            {"value": "{\"id\": \"not a long\", \"amount\": 1}"}
        ]}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("records[0]"), "{}", text(&r));
    let r = call(
        &c,
        "produce",
        json!({"topic": topic, "schema": "mcp-no-such-subject", "records": [{"value": "{}"}]}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));

    let s = ok(&call(&c, "consume", json!({"topic": topic})).await);
    assert_eq!(s["records"].as_array().unwrap().len(), 1);
    let rec = &s["records"][0];
    assert_eq!(rec["value"], json!({"id": 7, "amount": 2.5}));
    assert_eq!(rec["value_encoding"], "json");
    assert_eq!(rec["value_schema"]["format"], "avro");
    assert_eq!(rec["value_schema"]["id"], id);
    assert_eq!(rec["value_schema"]["subject"], subject.as_str());
    assert!(
        rec["value_bytes"].as_u64().unwrap() >= 5,
        "framed: magic byte + ID"
    );
    assert!(rec["key_schema"].is_null());
    let raw = ok(&call(&c, "consume", json!({"topic": topic, "decode": false})).await);
    assert_ne!(raw["records"][0]["value_encoding"], "json");
    assert!(raw["records"][0]["value_schema"].is_null());
    let s = ok(&call(
        &c,
        "get_record",
        json!({"topic": topic, "partition": 0, "offset": offset}),
    )
    .await);
    assert_eq!(s["record"]["value"]["id"], 7);
    assert_eq!(s["record"]["value_schema"]["version"], 1);

    // Deletion: dry run by default, soft, then permanent.
    let s = ok(&call(&c, "delete_schema", json!({"subject": subject})).await);
    assert_eq!(
        (s["deleted"].clone(), s["versions"].clone()),
        (json!(false), json!([1]))
    );
    assert_eq!(
        ok(&call(&c, "list_schemas", json!({"filter": subject})).await)["total"],
        1
    );
    let s = ok(&call(
        &c,
        "delete_schema",
        json!({"subject": subject, "dry_run": false}),
    )
    .await);
    assert_eq!(s["deleted"], true);
    assert_eq!(
        ok(&call(&c, "list_schemas", json!({"filter": subject})).await)["total"],
        0
    );
    let r = call(
        &c,
        "delete_schema",
        json!({"subject": subject, "dry_run": false}),
    )
    .await;
    assert_eq!(r.is_error, Some(true), "already soft-deleted");
    assert!(text(&r).contains("permanent"), "{}", text(&r));
    let s = ok(&call(
        &c,
        "delete_schema",
        json!({"subject": subject, "permanent": true, "dry_run": false}),
    )
    .await);
    assert_eq!(s["permanent"], true);

    // A record framed with an ID the registry doesn't know stays readable as
    // raw data, with a warning.
    ok(&call(
        &c,
        "produce",
        json!({"topic": topic, "records": [
            {"value": "AAAPQj8BAg==", "encoding": "base64"}
        ]}),
    )
    .await);
    let s = ok(&call(&c, "consume", json!({"topic": topic, "start": "-1"})).await);
    let rec = &s["records"][0];
    assert_ne!(rec["value_encoding"], "json", "{s}");
    assert!(rec["value_schema"].is_null());
    assert!(!s["warnings"].as_array().unwrap().is_empty(), "{s}");

    ok(&call(
        &c,
        "delete_topic",
        json!({"topic": topic, "dry_run": false}),
    )
    .await);
}
