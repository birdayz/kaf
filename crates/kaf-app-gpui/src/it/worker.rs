//! Exercise the real dispatcher from a profile on disk, without a window or GPU.

use std::collections::BTreeMap;

use kaf_core::partition::Partitioner::{Java, Librdkafka};
use kaf_core::record_codec::InteractiveEncoding;
use kaf_core::schema_admin::ActionKind;
use serde_json::json;

use super::*;
use crate::source::{self, Backend, Cmd, Status};

pub(super) async fn start(cluster: serde_json::Value) -> Backend {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config");
    std::fs::write(&path, json!({"clusters": [cluster]}).to_string()).unwrap();
    let mut worker = source::start(
        source::Mode::Kafka,
        Some(path),
        Some("direct".into()),
        &mut None,
    )
    .unwrap();
    worker.tx.send(Cmd::Probe(0)).unwrap();
    assert!(matches!(
        next_msg(&mut worker.rx).await,
        Msg::Status {
            cluster: 0,
            status: Status::Connecting,
        }
    ));
    match next_msg(&mut worker.rx).await {
        Msg::Status {
            cluster: 0,
            status: Status::Ok { .. },
        } => worker,
        Msg::Status { status, .. } => panic!("probe failed: {status:?}"),
        _ => panic!("expected cluster status"),
    }
}

async fn register(worker: &mut Backend, name: &str, schema: &str) -> Result<String, String> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key.avsc");
    std::fs::write(&path, schema).unwrap();
    let mut action = ActionKind::Register.form(Some(name), None);
    action.values[1] = path.to_str().unwrap().into();
    action.values[5] = name.into(); // typed confirmation
    worker.tx.send(Cmd::SchemaAction(0, 10, action)).unwrap();
    match next_msg(&mut worker.rx).await {
        Msg::SchemaResult {
            cluster: 0,
            req: 10,
            result,
        } => result,
        _ => panic!("expected registration result"),
    }
}

async fn worker_detail(
    worker: &mut Backend,
    name: &str,
    req: u64,
    show_deleted: bool,
    pin: Option<i32>,
) -> SubjectDetail {
    worker
        .tx
        .send(Cmd::SubjectDetail(0, req, name.into(), show_deleted, pin))
        .unwrap();
    let Msg::SubjectDetail {
        cluster,
        req: echoed,
        name: subject,
        result,
    } = next_msg(&mut worker.rx).await
    else {
        panic!("expected subject detail for request {req}")
    };
    assert_eq!((cluster, echoed), (0, req));
    assert_eq!(subject, name);
    result.unwrap()
}

async fn check_pinned_history(worker: &mut Backend, registry: &RegistryClient, name: &str) {
    // Extend AVRO_V1 with distinct, compatible fields. The 60 recent versions
    // are v8..v67; neither the old pins nor their predecessors fit that window.
    let subject = Subject::new(name);
    let mut ids = BTreeMap::new();
    for version in 2..=67 {
        let schema = json!({
            "type": "record", "name": "A", "namespace": "gpui",
            "fields": [
                {"name": "a", "type": "string"},
                {"name": format!("field_{version}"), "type": "int", "default": 0}
            ]
        });
        let writer = NewSchema::new(SchemaType::Avro, schema.to_string());
        let registered = registry.register(&subject, &writer, false).await.unwrap();
        ids.insert(version, registered.id);
    }
    assert_eq!(
        registry
            .delete_version(&subject, Version::Number(3), false)
            .await
            .unwrap(),
        3
    );

    // Retry a missing writer with Show deleted, then toggle it for an active
    // pin. Previous must skip the deleted v3 only on active-only requests.
    for (req, deleted, pin, first, previous) in [
        (13, false, Some(3), 8, 7),
        (14, true, None, 8, 7),
        (15, true, Some(3), 3, 2),
        (16, false, Some(4), 4, 2),
        (17, true, Some(4), 4, 3),
    ] {
        let detail = worker_detail(worker, name, req, deleted, pin).await;
        assert_eq!(detail.version_count, if deleted { 67 } else { 66 });
        let expected = (first < 8).then_some(first).into_iter().chain(8..=67);
        assert!(
            detail.versions.iter().map(|v| v.version).eq(expected),
            "unexpected history for request {req} (deleted={deleted}, pin={pin:?})"
        );
        let recent = usize::from(first < 8);
        assert_eq!(detail.extra_previous.len(), 1 + recent);
        for (row, version) in [
            (&detail.versions[0], first),
            (detail.previous(0).unwrap(), previous),
            (detail.previous(recent).unwrap(), 7),
        ] {
            assert_eq!(
                (row.version, row.id, row.deleted),
                (version, ids[&version], version == 3),
                "request {req}"
            );
        }
    }
}

async fn check_incoming_references(
    worker: &mut Backend,
    registry: &RegistryClient,
    name: &str,
    envelope: &str,
) {
    // Select v8, not the current pin (v4) or latest (v67). Only v8 is
    // referenced, by a writer added after the detail was loaded.
    let mut schema = NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"Envelope","fields":[{"name":"body","type":"gpui.A"}]}"#,
    );
    schema.references.push(Reference {
        name: "gpui.A".into(),
        subject: name.into(),
        version: 8,
    });
    let parent = registry
        .register(&Subject::new(envelope), &schema, false)
        .await
        .unwrap();
    for (req, selected, expected) in [(18, 8, vec![parent.id]), (19, 67, vec![])] {
        worker
            .tx
            .send(Cmd::ReferencedBy(0, req, name.into(), selected))
            .unwrap();
        let Msg::ReferencedBy {
            cluster,
            req: echoed,
            name: subject,
            version,
            result,
        } = next_msg(&mut worker.rx).await
        else {
            panic!("expected incoming references for request {req}")
        };
        assert_eq!((cluster, echoed, version), (0, req, selected));
        assert_eq!(subject, name);
        assert_eq!(
            result.unwrap(),
            expected,
            "incoming IDs for {name}@{selected}"
        );
    }
}

async fn produce(
    worker: &mut Backend,
    req: u64,
    topic: &str,
    subject: &str,
    key: Bytes,
) -> Result<String, String> {
    let draft = Produce {
        topic: topic.into(),
        record: ProduceRecord {
            key: Some(key),
            value: Some(Bytes::from_static(b"payload")),
            ..Default::default()
        },
        encoding: InteractiveEncoding {
            key_schema: subject.into(),
            placement: "prefix".into(),
            ..Default::default()
        },
    };
    worker
        .tx
        .send(Cmd::Produce(0, req, Box::new(draft)))
        .unwrap();
    match next_msg(&mut worker.rx).await {
        Msg::Produced {
            cluster: 0,
            req: echoed,
            result,
        } if echoed == req => result,
        _ => panic!("expected delivery result for {req}"),
    }
}

// CreateTopics can succeed before ListOffsets can route to the leader. A
// read-only worker never produces a record that would wait for that metadata.
async fn create_ready_topic(client: &Client, name: &str, partitions: i32) {
    let topic = NewTopicSpec {
        name: name.into(),
        partitions,
        replication_factor: 1,
        configs: vec![],
    };
    assert!(
        client.create_topic_and_wait(&topic, false).await.unwrap(),
        "timed out waiting for leaders of {name}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_only_rejects_writes_but_allows_lookup() {
    let (Some(url), Ok(brokers)) = (registry_url(), std::env::var("KAF_TEST_BROKERS")) else {
        return eprintln!("KAF_TEST_BROKERS and KAF_TEST_SCHEMA_REGISTRY required; skipping");
    };
    let guard = Cleanup::new(&brokers).with_registry(&url);
    let topic = guard.topic(unique("gpui-it-read-only"));
    let name = guard.subject(format!("{topic}-writer"));
    let subject = Subject::new(&name);
    let e = env(&brokers).await;
    create_ready_topic(&e.client, &topic, 1).await;
    let registry = RegistryClient::new(RegistryConfig::new(&url)).unwrap();
    let id = registry
        .register(&subject, &NewSchema::new(SchemaType::Avro, AVRO_V1), false)
        .await
        .unwrap()
        .id;
    let mut worker = start(json!({
        "name":"reader", "brokers":brokers.split(',').collect::<Vec<_>>(),
        "schema-registry-url":url, "read-only":true
    }))
    .await;

    // Bypass the UI guards with a compatible change and a valid schema-backed record.
    let err = register(&mut worker, &name, AVRO_V2).await.unwrap_err();
    assert!(err.contains("read-only"), "{err}");
    let key = Bytes::from_static(br#"{"a":"valid"}"#);
    let err = produce(&mut worker, 11, &topic, &name, key)
        .await
        .unwrap_err();
    assert!(err.contains("read-only"), "{err}");

    let mut lookup = ActionKind::Lookup.form(None, None);
    lookup.values[0] = format!("id:{id}");
    worker.tx.send(Cmd::SchemaAction(0, 12, lookup)).unwrap();
    let Msg::SchemaResult {
        cluster: 0,
        req: 12,
        result,
    } = next_msg(&mut worker.rx).await
    else {
        panic!("expected schema lookup")
    };
    let found = result.unwrap();
    assert!(found.contains(&format!("{name}@1")), "{found}");
    assert_eq!(registry.versions(&subject, true).await.unwrap(), [1]);
    let marks = e.client.watermarks(&topic, &[0]).await.unwrap();
    assert_eq!(marks[&0].as_ref().unwrap().high, 0);
}

const PARTITIONS: i32 = 7;

/// The registry assigns the ID at runtime. Pick keys whose intended partition
/// distinguishes the configured hash of the wire key from the default hash,
/// the editable JSON and the Avro datum without its prefix (audit P3).
fn key_for_partition(id: i32, partition: i32) -> (Bytes, Bytes) {
    for i in 0..1024 {
        let value = format!("key-{i}");
        let json = Bytes::from(format!(r#"{{"a":"{value}"}}"#));
        let mut frame = vec![0];
        frame.extend(id.to_be_bytes());
        // AVRO_V1 has one string field. Its short length fits one zigzag byte.
        frame.push(2 * value.len() as u8);
        frame.extend(value.as_bytes());
        let raw = Librdkafka.partition(&json, PARTITIONS);
        let default = Java.partition(&frame, PARTITIONS);
        if Librdkafka.partition(&frame, PARTITIONS) == partition
            && raw != default
            && raw != partition
            && default != partition
            && Java.partition(&json, PARTITIONS) != partition
            && Librdkafka.partition(&frame[5..], PARTITIONS) != partition
        {
            return (json, frame.into());
        }
    }
    panic!("no distinguishing key for schema {id} and partition {partition}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registration_and_framed_key_partitioning() {
    let (Some(url), Ok(brokers)) = (registry_url(), std::env::var("KAF_TEST_BROKERS")) else {
        return eprintln!("KAF_TEST_BROKERS and KAF_TEST_SCHEMA_REGISTRY required; skipping");
    };
    let guard = Cleanup::new(&brokers).with_registry(&url);
    let topic = guard.topic(unique("gpui-it-partition"));
    // Cleanup runs in registration order. Delete Envelope before its dependency.
    let envelope = guard.subject(format!("{topic}-envelope"));
    let name = guard.subject(format!("{topic}-writer"));
    let e = env(&brokers).await;
    create_ready_topic(&e.client, &topic, PARTITIONS).await;
    let mut worker = start(json!({
        "name":"writer", "brokers":brokers.split(',').collect::<Vec<_>>(),
        "schema-registry-url":url, "partitioner":"librdkafka"
    }))
    .await;
    let reply = register(&mut worker, &name, AVRO_V1).await.unwrap();
    let registry = RegistryClient::new(RegistryConfig::new(&url)).unwrap();
    let writer = registry
        .version(&Subject::new(&name), Version::Latest, false)
        .await
        .unwrap();
    assert_eq!(writer.version, 1);
    assert!(
        reply.contains(&name) && reply.contains(&format!("ID {}", writer.id)),
        "{reply}"
    );
    worker.tx.send(Cmd::ListSubjects(0, 11, None)).unwrap();
    let Msg::Subjects {
        cluster: 0,
        req: 11,
        result,
        ..
    } = next_msg(&mut worker.rx).await
    else {
        panic!("expected subjects after registration")
    };
    assert!(result.unwrap().subjects.contains(&name));

    let detail = worker_detail(&mut worker, &name, 12, false, None).await;
    assert_eq!(detail.versions.len(), 1);
    let row = &detail.versions[0];
    assert_eq!((row.version, row.id), (writer.version, writer.id));
    assert_eq!(row.schema, writer.schema);

    let mut expected = BTreeMap::new();
    for partition in [1, 3, 5] {
        let (key, frame) = key_for_partition(writer.id, partition);
        let reply = produce(&mut worker, 20 + partition as u64, &topic, &name, key)
            .await
            .unwrap();
        assert!(reply.contains(&format!("partition {partition}")), "{reply}");
        expected.insert(partition, frame);
    }

    // Verify the raw keys and actual partitions independently of the worker's acknowledgements.
    let mut stream = e
        .client
        .consume(&ConsumeOptions {
            topic,
            partitions: None,
            start: StartOffset::Earliest,
            follow: false,
            read_committed: false,
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(batch) = stream.next_batch().await.unwrap() {
            for record in batch {
                let frame = expected
                    .remove(&record.partition)
                    .expect("unexpected partition");
                assert_eq!(record.key, Some(frame));
            }
        }
    })
    .await
    .expect("broker read timed out");
    assert!(expected.is_empty(), "missing records: {expected:?}");

    check_pinned_history(&mut worker, &registry, &name).await;
    check_incoming_references(&mut worker, &registry, &name, &envelope).await;

    drop(guard);
    let remaining = registry.subjects(None, true).await.unwrap();
    for subject in [envelope, name] {
        assert!(!remaining.contains(&subject), "cleanup left {subject}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_slot_closes_its_connection() {
    let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
        return eprintln!("KAF_TEST_BROKERS not set; skipping");
    };
    let mut worker =
        start(json!({"name": "it", "brokers": brokers.split(',').collect::<Vec<_>>()})).await;
    let topics = async |worker: &mut Backend| {
        worker.tx.send(Cmd::ListTopics(0)).unwrap();
        loop {
            if let Msg::Topics {
                cluster: 0, result, ..
            } = next_msg(&mut worker.rx).await
            {
                return result;
            }
        }
    };
    assert!(topics(&mut worker).await.is_ok(), "connected");
    worker.tx.send(Cmd::DropCluster(0)).unwrap();
    worker.tx.send(Cmd::ListTopics(0)).unwrap();
    match next_msg(&mut worker.rx).await {
        Msg::Topics {
            cluster: 0,
            result: Err(e),
            ..
        } => assert_eq!(e, "not connected"),
        _ => panic!("expected the dropped slot's topics to fail"),
    }
}
