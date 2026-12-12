//! Exercise the real session worker, bypassing UI checks and request construction.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kaf_core::codec::registry::NewSchema;
use kaf_core::codec::{RegistryClient, RegistryConfig, SchemaType, Subject};
use kaf_core::config::Config;
use kaf_core::partition::Partitioner;
use kaf_core::profile::{Overrides, Profile};
use kaf_core::record_codec::InteractiveEncoding;
use kaf_core::schema_admin::ActionKind;
use kaf_testkit::registry::{route, serve, serve_with};
use kaf_testkit::{Cleanup, unique};
use kaf_tui::model::Failure;
use kaf_tui::mutate::{CreateTopicSpec, Mutation, ProduceSpec};
use kaf_tui::source::{Envelope, Focus, Request, Session, Target, Update};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use super::{brokers, mutated, wait_for, window};

fn worker(brokers: &str, url: &str, read_only: bool) -> (Session, UnboundedReceiver<Envelope>) {
    let config = Config::parse(&format!(
        "current-cluster: t\nclusters:\n  - name: t\n    brokers: [{brokers}]\n    cache: false\n    schema-registry-url: {url}\n    read-only: {read_only}\n    partitioner: librdkafka\n"
    )).unwrap();
    let profile = Profile::select(&config, &Overrides::default()).unwrap();
    let (tx, rx) = unbounded_channel();
    let session = Session::spawn(
        &tokio::runtime::Handle::current(),
        Target::Live(Box::new(profile)),
        7,
        tx,
    );
    (session, rx)
}

fn register(name: &str) -> Mutation {
    let mut action = ActionKind::Register.form(Some(name), None);
    action.values[1] = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../examples/schemas/payment.avsc"
    )
    .into();
    action.values[5] = name.into(); // typed confirmation
    Mutation::Schema(action)
}

fn produce(topic: &str, id: i32, key: &str) -> Mutation {
    Mutation::Produce(ProduceSpec {
        topic: topic.into(),
        key: Some(key.into()),
        value: Some("payload".into()),
        encoding: Box::new(InteractiveEncoding {
            key_schema: format!("id:{id}"),
            ..Default::default()
        }),
        ..Default::default()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_blocks_writes_but_lookups_and_writable_framed_key_partitioning_work() {
    let (Some(b), Ok(url)) = (brokers(), std::env::var("KAF_TEST_REGISTRY_URL")) else {
        eprintln!("KAF_TEST_BROKERS or KAF_TEST_REGISTRY_URL not set; skipping worker test");
        return;
    };
    let guard = Cleanup::new(&b).with_registry(&url);
    let topic = guard.topic(unique("tui-sr"));
    let key_subject = Subject::new(guard.subject(format!("{topic}-key")));
    let forbidden = guard.subject(format!("{topic}-forbidden"));
    let reg = RegistryClient::new(RegistryConfig::new(&url)).unwrap();
    let record_name = topic.replace('-', "_");
    let schema =
        json!({"type":"record", "name":record_name, "fields":[{"name":"n", "type":"int"}]});
    let id = reg
        .register(
            &key_subject,
            &NewSchema::new(SchemaType::Avro, schema.to_string()),
            false,
        )
        .await
        .unwrap()
        .id;
    let (writer, mut writes) = worker(&b, &url, false);
    const PARTITIONS: i32 = 7;
    writer.send(Request::Mutate(
        1,
        Mutation::CreateTopic(CreateTopicSpec {
            name: topic.clone(),
            partitions: Some(PARTITIONS),
            ..Default::default()
        }),
    ));
    mutated(&mut writes, "create").await.unwrap();

    let (reader, mut reads) = worker(&b, &url, true);
    let mut lookup = ActionKind::Lookup.form(None, None);
    lookup.values[0] = format!("id:{id}");
    reader.send(Request::Mutate(1, Mutation::Schema(lookup)));
    let found = mutated(&mut reads, "read-only lookup").await.unwrap();
    assert!(found.contains(&record_name), "{found}");
    for (number, request) in [
        (2, register(&forbidden)),
        (3, produce(&topic, id, r#"{"n":1}"#)),
    ] {
        reader.send(Request::Mutate(number, request));
        let error = mutated(&mut reads, "rejected write").await.unwrap_err();
        assert!(error.message.contains("read-only"), "{error:?}");
    }
    assert!(
        !reg.subjects(None, false)
            .await
            .unwrap()
            .contains(&forbidden)
    );
    reader.send(Request::Focus(Focus::Messages(topic.clone())));
    assert_eq!(window(&mut reads, &topic).await.total, 0);
    drop(reader);

    // Audit P3: pick two different partitions that neither the editable JSON
    // nor the default Java hash would select. The assigned ID varies by run.
    let mut expected = Vec::new();
    for n in 1u8..64 {
        let key = format!(r#"{{"n":{n}}}"#);
        let mut frame = vec![0];
        frame.extend(id.to_be_bytes());
        frame.push(n * 2); // one Avro int, positive zig-zag, single byte
        let partition = Partitioner::Librdkafka.partition(&frame, PARTITIONS);
        if [
            Partitioner::Librdkafka.partition(key.as_bytes(), PARTITIONS),
            Partitioner::Java.partition(key.as_bytes(), PARTITIONS),
            Partitioner::Java.partition(&frame, PARTITIONS),
        ]
        .contains(&partition)
            || expected.iter().any(|(p, _)| *p == partition)
        {
            continue;
        }
        writer.send(Request::Mutate(u64::from(n) + 1, produce(&topic, id, &key)));
        mutated(&mut writes, "unpartitioned produce").await.unwrap();
        expected.push((partition, frame));
        if expected.len() == 2 {
            break;
        }
    }
    assert_eq!(expected.len(), 2);
    writer.send(Request::Focus(Focus::Messages(topic.clone())));
    let delivered = window(&mut writes, &topic).await;
    assert_eq!(delivered.rows.len(), expected.len());
    for (partition, key) in expected {
        assert!(
            delivered
                .rows
                .iter()
                .any(|row| row.record.partition == partition
                    && row.record.key.as_deref() == Some(key.as_slice()))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn confirmed_registration_invalidates_a_subject_list_already_in_flight() {
    let Some(b) = brokers() else { return };
    let subject = unique("tui-sr");
    let name = subject.clone();
    let started = Arc::new(Notify::new());
    let old_read = started.clone();
    let (release, gate) = std::sync::mpsc::channel();
    let gate = Mutex::new(gate);
    let registered = AtomicBool::new(false);
    let server = serve_with(move |method, target, _, body| {
        let schema = include_str!("../../../../examples/schemas/payment.avsc");
        // Hold HTTP responses, not the worker. The POST must complete
        // while both old reads (including the unfocused one) are outstanding.
        let hold_snapshot = || {
            old_read.notify_one();
            tokio::task::block_in_place(|| {
                gate.lock().unwrap().recv_timeout(Duration::from_secs(8))
            })
            .unwrap();
        };
        let response = match (method, target) {
            ("GET", "/contexts") => json!(["."]),
            ("GET", "/config?defaultToGlobal=true") => json!({"compatibilityLevel":"BACKWARD"}),
            ("GET", "/mode?defaultToGlobal=true") => json!({"mode":"READWRITE"}),
            ("GET", "/subjects") if registered.load(Ordering::Acquire) => json!([name]),
            ("GET", "/subjects") => {
                hold_snapshot();
                json!([])
            }
            ("GET", path) if path == format!("/subjects/{name}/versions") => {
                hold_snapshot();
                return (
                    404,
                    json!({"error_code":40401,"message":"Subject not found"}).to_string(),
                    vec![],
                );
            }
            ("POST", path)
                if path == format!("/subjects/{name}/versions")
                    && serde_json::from_str::<Value>(body).ok()
                        == Some(json!({"schema":schema})) =>
            {
                registered.store(true, Ordering::Release);
                json!({"id":7,"version":1,"schemaType":"AVRO","schema":schema})
            }
            ("DELETE", _) => json!([1]),
            _ => {
                return (
                    404,
                    json!({"error_code":40401,"message":"Subject not found"}).to_string(),
                    vec![],
                );
            }
        };
        (200, response.to_string(), vec![])
    })
    .await;
    let guard = Cleanup::registry_only(&server.url);
    guard.subject(subject.clone());
    let (session, mut rx) = worker(&b, &server.url, false);
    for focus in [Focus::Subject(subject.clone(), None), Focus::Schemas(None)] {
        session.send(Request::Focus(focus));
        tokio::time::timeout(Duration::from_secs(15), started.notified())
            .await
            .unwrap();
    }
    session.send(Request::Mutate(1, register(&subject)));
    let reply = mutated(&mut rx, "registration").await.unwrap();
    assert!(reply.contains(&format!("{subject} v1 · ID 7")), "{reply}");
    release.send(()).unwrap(); // old subject detail
    release.send(()).unwrap(); // old list
    // The usual polling interval is ten seconds. Require an immediate
    // follow-up, and inspect the *first* list instead of skipping stale ones.
    let next = wait_for(&mut rx, "refetched subjects", |u| match u {
        Update::Subject(..) => panic!("a pre-registration subject response escaped"),
        Update::Schemas(None, r) => Some(r.unwrap()),
        _ => None,
    });
    let view = tokio::time::timeout(Duration::from_secs(5), next)
        .await
        .unwrap();
    assert_eq!(view.subjects, [subject]);
    assert_eq!(view.compatibility.as_deref(), Some("BACKWARD"));
    assert_eq!(view.mode.as_deref(), Some("READWRITE"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_bodies_never_enter_browser_or_producer_failures() {
    let Some(b) = brokers() else { return };
    let guard = Cleanup::new(&b);
    let topic = guard.topic(unique("tui-sr"));
    let denied = r#"{"error_code":40301,"message":"Rejected: private-token"}"#;
    let invalid = r#"{"metadata":{"sensitive":["token"],"properties":{"token":"private-token"}}}"#;
    let server = serve(vec![
        route("GET", "/subjects", 403, denied),
        route("GET", &format!("/subjects/{topic}/versions"), 200, "[1]"),
        route(
            "GET",
            &format!("/subjects/{topic}/versions/1"),
            200,
            invalid,
        ),
        route("GET", "/schemas/ids/7", 403, denied),
        route("GET", "/schemas/ids/8", 200, invalid),
    ])
    .await;
    let (session, mut rx) = worker(&b, &server.url, false);
    let check = |failure: Failure, coded: bool| {
        assert!(!format!("{failure:?}").contains("private-token"));
        assert!(!failure.hints.is_empty());
        if coded {
            assert!(
                failure.message.contains("HTTP 403") && failure.message.contains("40301"),
                "{failure:?}"
            );
        } else {
            assert!(
                failure.message.to_lowercase().contains("unexpected"),
                "{failure:?}"
            );
        }
    };
    session.send(Request::Focus(Focus::Schemas(None)));
    let list = wait_for(&mut rx, "list denied", |u| match u {
        Update::Schemas(None, result) => Some(result),
        _ => None,
    })
    .await;
    check(list.unwrap_err(), true);
    session.send(Request::Focus(Focus::Subject(topic.clone(), None)));
    let detail = wait_for(&mut rx, "malformed version", |u| match u {
        Update::Subject(_, None, result) => Some(result),
        _ => None,
    })
    .await;
    check(detail.unwrap_err(), false);
    for id in [7, 8] {
        session.send(Request::Mutate(1, produce(&topic, id, "1")));
        check(
            mutated(&mut rx, "selector failure").await.unwrap_err(),
            id == 7,
        );
    }
}
