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

const READ: [&str; 13] = [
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
    "diagnose",
];
const WRITE: [&str; 4] = [
    "produce",
    "create_topic",
    "alter_topic_config",
    "reset_group_offsets",
];
const ADMIN: [&str; 4] = [
    "delete_topic",
    "delete_records",
    "delete_group",
    "delete_group_offsets",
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
    let r = call(&c, "describe_topic", json!({"topic": "x"})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("not available"), "{}", text(&r));

    // Deletions validate arguments first.
    let r = call(
        &c,
        "reset_group_offsets",
        json!({"group": "g", "topics": ["t"], "to": "soon"}),
    )
    .await;
    assert!(text(&r).contains("invalid target"), "{}", text(&r));

    // Unreachable cluster: a connection error with a hint, within the deadline.
    let r = call(&c, "list_topics", json!({})).await;
    assert_eq!(r.is_error, Some(true));
    assert!(text(&r).contains("hint:"), "{}", text(&r));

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

#[tokio::test]
async fn list_topics_against_broker() {
    let Some(brokers) = brokers() else { return };
    let topic = format!("mcp-it-{}", std::process::id());
    let kafka = krafka::Kafka::builder(brokers.clone())
        .connect()
        .await
        .expect("connect to KAF_TEST_BROKERS");
    let admin = kafka.admin();
    admin
        .create_topics(
            [krafka::admin::NewTopic::new(topic.clone(), 3, 1).unwrap()],
            krafka::admin::CreateTopicsOptions::default(),
        )
        .await
        .expect("create topic");

    let sel = Selection {
        brokers: Some(vec![brokers]),
        ..Default::default()
    };
    let c = connect("", sel, Tier::Read).await;

    // Topic metadata can take a moment to propagate.
    let mut found = None;
    for _ in 0..20 {
        let r = call(&c, "list_topics", json!({"filter": topic})).await;
        assert_eq!(r.is_error, Some(false), "{}", text(&r));
        let s = r.structured_content.unwrap();
        if s["total"] == 1 {
            found = Some(s);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let s = found.expect("topic listed");
    assert_eq!(s["topics"][0]["name"], topic.as_str());
    assert_eq!(s["topics"][0]["partitions"], 3);
    assert_eq!(s["truncated"], false);
    assert_eq!(s["cluster"], "local");

    // Pagination with a limit of 1 over a glob.
    let r = call(&c, "list_topics", json!({"filter": "*", "limit": 1})).await;
    let s = r.structured_content.unwrap();
    if s["total"].as_u64().unwrap() > 1 {
        assert_eq!(s["truncated"], true);
        let cursor = s["next_cursor"].as_str().unwrap().to_string();
        let r = call(
            &c,
            "list_topics",
            json!({"filter": "*", "limit": 1, "cursor": cursor}),
        )
        .await;
        let s2 = r.structured_content.unwrap();
        assert!(s2["topics"][0]["name"].as_str().unwrap() > cursor.as_str());
    }

    let r = call(&c, "partition_for", json!({"topic": topic, "key": "k"})).await;
    assert_eq!(r.is_error, Some(false), "{}", text(&r));
    assert_eq!(r.structured_content.unwrap()["partitions"], 3);

    let r = call(&c, "cluster_info", json!({})).await;
    assert_eq!(r.is_error, Some(false), "{}", text(&r));
    assert!(
        !r.structured_content.unwrap()["brokers"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let r = call(
        &c,
        "partition_for",
        json!({"topic": "mcp-does-not-exist", "key": "k"}),
    )
    .await;
    assert_eq!(r.is_error, Some(true));

    let _ = admin
        .delete_topics(
            [topic.as_str()],
            krafka::admin::DeleteTopicsOptions::default(),
        )
        .await;
}
