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
    let url = std::env::var("KAF_TEST_SCHEMA_REGISTRY")
        .or_else(|_| std::env::var("KAF_TEST_REGISTRY_URL"));
    let (Some(b), Ok(url)) = (brokers(), url) else {
        eprintln!("KAF_TEST_BROKERS or registry URL not set; skipping worker test");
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

    // Audit P3: distinguish the complete frame from both editable JSON and
    // the unframed Avro datum, as well as the default Java hash.
    let mut expected = Vec::new();
    for n in 1u8..64 {
        let key = format!(r#"{{"n":{n}}}"#);
        let mut frame = vec![0];
        frame.extend(id.to_be_bytes());
        frame.push(n * 2); // one Avro int, positive zig-zag, single byte
        let partition = Partitioner::Librdkafka.partition(&frame, PARTITIONS);
        if [
            Partitioner::Librdkafka.partition(key.as_bytes(), PARTITIONS),
            Partitioner::Librdkafka.partition(&frame[5..], PARTITIONS),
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

const PAYMENT: &str = include_str!("../../../../examples/schemas/payment.avsc");
const ORDER: &str =
    r#"{"type":"record","name":"Order","fields":[{"name":"payment","type":"shop.Payment"}]}"#;

struct Backup(std::path::PathBuf);

impl Drop for Backup {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn payment_backup(subject: &str) -> Backup {
    // The dependency at source v3 becomes v1 or v2 on registration. The
    // parent must use that destination version, not the source version.
    let path = std::env::temp_dir().join(unique("tui-sr"));
    std::fs::create_dir(&path).unwrap();
    let backup = Backup(path);
    let parent = format!("{subject}-order");
    let reference = json!({"name":"shop.Payment", "subject":subject, "version":3});
    for (name, version, id, schema, refs) in [
        (subject, 3, 10, PAYMENT, json!([])),
        (parent.as_str(), 1, 11, ORDER, json!([reference])),
    ] {
        let dir = backup.0.join(name);
        std::fs::create_dir(&dir).unwrap();
        let data = json!({"subject":name, "version":version, "id":id, "schema_type":"avro", "schema":schema, "references":refs});
        std::fs::write(dir.join(format!("v{version}.json")), data.to_string()).unwrap();
    }
    backup
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn confirmed_registration_invalidates_a_subject_list_already_in_flight() {
    let Some(b) = brokers() else { return };
    write_with_delayed_read(&b, DelayedRead::List, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_import_reports_the_parent_failure_and_refreshes_the_dependency() {
    let Some(b) = brokers() else { return };
    write_with_delayed_read(&b, DelayedRead::List, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn confirmed_registration_invalidates_a_subject_detail_already_in_flight() {
    let Some(b) = brokers() else { return };
    write_with_delayed_read(&b, DelayedRead::Subject, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_import_refreshes_a_subject_detail_already_in_flight() {
    let Some(b) = brokers() else { return };
    write_with_delayed_read(&b, DelayedRead::Subject, true).await;
}

enum DelayedRead {
    List,
    Subject,
}

async fn write_with_delayed_read(brokers: &str, read: DelayedRead, partial_import: bool) {
    let subject = unique("tui-sr");
    let name = subject.clone();
    let versions = format!("/subjects/{name}/versions");
    // The list gains a new subject. The detail gains a second writer that
    // widens the existing Payment.id from int to long.
    let mut previous = serde_json::from_str::<Value>(PAYMENT).unwrap();
    previous["fields"][0]["type"] = json!("int");
    let (focus, delayed, stale, fresh, version) = match read {
        DelayedRead::List => (
            Focus::Schemas(None),
            "/subjects".into(),
            json!([]),
            json!([name]),
            1,
        ),
        DelayedRead::Subject => (
            Focus::Subject(name.clone(), None),
            versions.clone(),
            json!([1]),
            json!([1, 2]),
            2,
        ),
    };
    let settings = match read {
        DelayedRead::List => String::new(),
        DelayedRead::Subject => format!("/{name}"),
    };
    let config = format!("/config{settings}?defaultToGlobal=true");
    let mode = format!("/mode{settings}?defaultToGlobal=true");
    let started = Arc::new(Notify::new());
    let old_read = started.clone();
    let (release, gate) = std::sync::mpsc::channel();
    let gate = Mutex::new(gate);
    let registered = AtomicBool::new(false);
    let server = serve_with(move |method, target, _, body| {
        let response = match (method, target) {
            ("GET", "/contexts") => json!(["."]),
            ("GET", path) if path == config => json!({"compatibilityLevel":"BACKWARD"}),
            ("GET", path) if path == mode => json!({"mode":"READWRITE"}),
            ("GET", path) if path == delayed && registered.load(Ordering::Acquire) => fresh.clone(),
            ("GET", path) if path == delayed => {
                // The worker must complete the mutation before this old
                // snapshot can be delivered. The state test covers both
                // completion orders when a second read is also in flight.
                old_read.notify_one();
                tokio::task::block_in_place(|| {
                    gate.lock().unwrap().recv_timeout(Duration::from_secs(8))
                })
                .unwrap();
                stale.clone()
            }
            ("GET", path) if version == 2 && path == format!("{versions}/1") => {
                json!({"subject":name,"version":1,"id":6,"schema":previous.to_string()})
            }
            ("GET", path)
                if path == format!("{versions}/{version}") && registered.load(Ordering::Acquire) =>
            {
                json!({"subject":name,"version":version,"id":7,"schema":PAYMENT})
            }
            ("POST", path)
                if path == versions
                    && serde_json::from_str::<Value>(body).ok() == Some(json!({"schema":PAYMENT})) =>
            {
                registered.store(true, Ordering::Release);
                json!({"id":7,"version":version,"schemaType":"AVRO","schema":PAYMENT})
            }
            ("POST", path)
                if path == format!("/subjects/{name}-order/versions")
                    && registered.load(Ordering::Acquire)
                    && serde_json::from_str::<Value>(body).ok()
                        == Some(json!({
                            "schema":ORDER,
                            "references":[{"name":"shop.Payment", "subject":name, "version":version}]
                        })) =>
            {
                return (
                    409,
                    json!({"error_code":409,"message":"Incompatible schema"}).to_string(),
                    vec![],
                );
            }
            ("DELETE", path)
                if path == format!("/subjects/{name}")
                    || path == format!("/subjects/{name}?permanent=true") =>
            {
                json!((1..=version).collect::<Vec<_>>())
            }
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
    let backup = partial_import.then(|| payment_backup(&subject));
    let (session, mut rx) = worker(brokers, &server.url, false);
    session.send(Request::Focus(focus));
    tokio::time::timeout(Duration::from_secs(15), started.notified())
        .await
        .unwrap();
    if let Some(backup) = backup {
        let parent = guard.subject(format!("{subject}-order"));
        let mut action = ActionKind::Import.form(None, None);
        action.values[0] = backup.0.to_str().unwrap().into();
        action.values[2] = "import".into();
        session.send(Request::Mutate(1, Mutation::Schema(action)));
        let error = mutated(&mut rx, "partial import").await.unwrap_err();
        assert!(
            error.message.contains(&parent) && error.message.contains("409"),
            "{error:?}"
        );
    } else {
        session.send(Request::Mutate(1, register(&subject)));
        let reply = mutated(&mut rx, "registration").await.unwrap();
        assert!(
            reply.contains(&format!("{subject} v{version} · ID 7")),
            "{reply}"
        );
    }
    release.send(()).unwrap();
    // The usual polling interval is ten seconds. Require an immediate
    // follow-up, and inspect the *first* reply instead of skipping stale ones.
    let next = wait_for(&mut rx, "refetched registry snapshot", |u| match u {
        Update::Schemas(..) | Update::Subject(..) => Some(u),
        _ => None,
    });
    let update = tokio::time::timeout(Duration::from_secs(5), next)
        .await
        .unwrap();
    match (read, update) {
        (DelayedRead::List, Update::Schemas(None, result)) => {
            let view = result.unwrap();
            assert_eq!(view.subjects, [subject]);
            assert_eq!(view.compatibility.as_deref(), Some("BACKWARD"));
            assert_eq!(view.mode.as_deref(), Some("READWRITE"));
        }
        (DelayedRead::Subject, Update::Subject(name, None, result)) => {
            assert_eq!(name, subject);
            let detail = result.unwrap();
            assert_eq!(detail.name, subject);
            assert_eq!(detail.latest, Some(2));
            assert_eq!(detail.versions.len(), 2);
            let old = &detail.versions[0];
            let new = &detail.versions[1];
            assert_eq!((old.version, old.id), (1, 6));
            assert_eq!((new.version, new.id), (2, 7));
            assert_eq!(new.schema, PAYMENT);
            assert_eq!(detail.compatibility.as_deref(), Some("BACKWARD"));
            assert_eq!(detail.mode.as_deref(), Some("READWRITE"));
        }
        (_, other) => panic!("wrong registry snapshot: {other:?}"),
    }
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
