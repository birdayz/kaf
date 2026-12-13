//! A schema file keeps the proof of the dependencies it was compiled with
//! through lookup, registration and compatibility checks; floating references
//! are only ever resolved by the file workflow.
use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    CodecError, Encoder, EncoderOptions, RegistryClient, RegistryError, SchemaType, Subject,
    Version,
};
use kaf_testkit::registry::{Mock, route, serve};
use serde_json::json;

#[path = "common/registry.rs"]
#[allow(dead_code)]
mod registry;
use registry::client;

const DEP: &str = r#"{"type":"record","name":"D","fields":[{"name":"x","type":"int"}]}"#;
const DEP_CHANGED: &str = r#"{"type":"record","name":"D","fields":[{"name":"x","type":"string"}]}"#;
const ROOT: &str = r#"{"type":"record","name":"R","fields":[{"name":"d","type":"D"}]}"#;
const LATEST: &str = "/subjects/dep/versions/latest";

fn dep(schema: &str) -> String {
    json!({"subject":"dep","version":1,"id":1,"schema":schema}).to_string()
}

fn floating(version: i32) -> Reference {
    Reference {
        name: "D".into(),
        subject: "dep".into(),
        version,
    }
}

fn file(version: i32) -> NewSchema {
    let mut schema = NewSchema::new(SchemaType::Avro, ROOT);
    schema.references.push(floating(version));
    schema
}

fn requests(server: &Mock) -> usize {
    server.recorded.requests.lock().unwrap().len()
}

#[tokio::test]
async fn direct_resolution_never_follows_latest() {
    let server = serve(vec![route("GET", LATEST, 200, &dep(DEP))]).await;
    let reg = client(&server);
    for version in [-1, 0] {
        let err = reg
            .resolve_references(&[floating(version)], ".")
            .await
            .unwrap_err();
        assert!(matches!(err, RegistryError::Config(_)), "{version}: {err}");
        let encoder = Encoder::new(reg.clone(), EncoderOptions::default());
        let err = encoder
            .from_file(
                "t",
                &file(version),
                Some(Subject::new("s")),
                false,
                false,
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, CodecError::Registry(RegistryError::Config(_))),
            "{version}: {err}"
        );
    }
    assert_eq!(requests(&server), 0);

    // The file resolver is the one place where latest becomes a number.
    let (prepared, docs) = reg.prepare_file(file(-1), ".").await.unwrap();
    assert_eq!(prepared.schema().references[0].version, 1);
    assert_eq!(docs[0].info.schema, DEP);
    assert_eq!(server.recorded.count("GET", LATEST), 1);
}

fn registration_server(dep_replies: &[&str]) -> Vec<kaf_testkit::registry::Route> {
    let mut latest = route("GET", LATEST, 200, &dep(dep_replies[0]));
    for reply in &dep_replies[1..] {
        latest.responses.push_back((200, dep(reply), vec![]));
    }
    vec![
        latest,
        route("GET", "/subjects/dep/versions/1", 200, &dep(dep_replies[0])),
        route(
            "POST",
            "/subjects/s/versions",
            200,
            r#"{"id":7,"version":1}"#,
        ),
        route("DELETE", "/subjects/s/versions/1", 200, "1"),
        route(
            "POST",
            "/subjects/s",
            404,
            r#"{"error_code":40401,"message":"no"}"#,
        ),
        route(
            "POST",
            "/compatibility/subjects/s/versions/latest",
            200,
            r#"{"is_compatible":true}"#,
        ),
    ]
}

async fn prepared(reg: &RegistryClient) -> kaf_codec::registry::PreparedSchema {
    reg.prepare_file(file(-1), ".").await.unwrap().0
}

#[tokio::test]
async fn a_prepared_file_registers_and_checks_when_its_dependencies_hold() {
    let server = serve(registration_server(&[DEP])).await;
    let reg = client(&server);
    let file = prepared(&reg).await;
    let subject = Subject::new("s");
    assert!(
        reg.check_compatibility_prepared(&subject, Version::Latest, &file, false)
            .await
            .unwrap()
            .is_compatible
    );
    let registered = reg.register_prepared(&subject, &file, false).await.unwrap();
    assert_eq!(registered.id, 7);
    assert_eq!(server.recorded.count("POST", "/subjects/s/versions"), 1);
}

/// Another reader of the same client sees a different dependency under the
/// number the file was compiled with: nothing may be sent for the file.
#[tokio::test]
async fn a_conflicting_latest_read_stops_every_prepared_operation() {
    let server = serve(registration_server(&[DEP, DEP_CHANGED])).await;
    let reg = client(&server);
    let file = prepared(&reg).await;
    reg.version(&Subject::new("dep"), Version::Latest, false)
        .await
        .unwrap_err();
    let subject = Subject::new("s");
    assert!(reg.lookup_prepared(&subject, &file, false).await.is_err());
    assert!(reg.register_prepared(&subject, &file, false).await.is_err());
    assert!(
        reg.check_compatibility_prepared(&subject, Version::Latest, &file, false)
            .await
            .is_err()
    );
    assert_eq!(posts(&server), 0, "no request carried the stale file");
}

async fn serve_and_prepare() -> (
    Mock,
    std::sync::Arc<RegistryClient>,
    kaf_codec::registry::PreparedSchema,
) {
    let server = serve(registration_server(&[DEP])).await;
    let reg = client(&server);
    let file = prepared(&reg).await;
    (server, reg, file)
}

fn posts(server: &Mock) -> usize {
    let r = server.recorded.requests.lock().unwrap();
    r.iter().filter(|q| q.starts_with("POST")).count()
}

/// A prepared file proves reads made by one client for one context; anything
/// else is refused before a request is sent.
#[tokio::test]
async fn a_prepared_file_is_bound_to_its_client_and_context() {
    let (server, reg, file) = serve_and_prepare().await;
    let other = client(&server);
    let subject = Subject::new("s");
    let registered = reg.register_prepared(&subject, &file, false).await.unwrap();
    assert_eq!(registered.version, Some(1));
    assert_eq!(posts(&server), 1);
    let before = requests(&server);
    for (who, target) in [
        (&other, &subject),
        (&reg, &Subject::in_context("s", ".billing")),
    ] {
        let errors = [
            who.lookup_prepared(target, &file, false).await.unwrap_err(),
            who.register_prepared(target, &file, false)
                .await
                .unwrap_err(),
            who.check_compatibility_prepared(target, Version::Latest, &file, false)
                .await
                .unwrap_err(),
            who.registration_version_prepared(target, &file, false, &registered)
                .await
                .unwrap_err(),
        ];
        for e in errors {
            assert!(matches!(e, RegistryError::Config(_)), "{e}");
        }
    }
    assert_eq!(requests(&server), before, "nothing was sent");
    let debug = format!("{file:?}");
    assert!(!debug.contains("proof") && !debug.contains("fields"));
    // The right client and context still work.
    assert_eq!(
        reg.registration_version_prepared(&subject, &file, false, &registered)
            .await
            .unwrap(),
        Some(1)
    );
}

/// The registry answered with the version already, so no request follows;
/// a dependency invalidated meanwhile must still fail the report.
#[tokio::test]
async fn a_late_invalidation_fails_even_an_offline_version_report() {
    let server = serve(registration_server(&[DEP, DEP_CHANGED])).await;
    let reg = client(&server);
    let file = prepared(&reg).await;
    let subject = Subject::new("s");
    let reported = reg.register_prepared(&subject, &file, false).await.unwrap();
    assert_eq!(reported.version, Some(1));
    assert_eq!(
        reg.registration_version_prepared(&subject, &file, false, &reported)
            .await
            .unwrap(),
        Some(1)
    );
    reg.version(&Subject::new("dep"), Version::Latest, false)
        .await
        .unwrap_err();
    let before = requests(&server);
    let err = reg
        .registration_version_prepared(&subject, &file, false, &reported)
        .await
        .unwrap_err();
    assert!(err.is_writer_error(), "{err}");
    assert_eq!(requests(&server), before);
}

/// The owner's own publication is part of the registration: deleting the
/// version it reported makes the number stale, with no request needed.
#[tokio::test]
async fn deleting_the_registered_owner_invalidates_the_offline_report() {
    let (server, reg, file) = serve_and_prepare().await;
    let subject = Subject::new("s");
    let registered = reg.register_prepared(&subject, &file, false).await.unwrap();
    assert_eq!(registered.version, Some(1));
    assert_eq!(
        reg.registration_version_prepared(&subject, &file, false, &registered)
            .await
            .unwrap(),
        Some(1)
    );
    reg.delete_version(&subject, Version::Number(1), false)
        .await
        .unwrap();
    let before = requests(&server);
    let err = reg
        .registration_version_prepared(&subject, &file, false, &registered)
        .await
        .unwrap_err();
    assert!(err.is_writer_error(), "{err}");
    assert_eq!(requests(&server), before);
}

const GUID_A: &str = "01010101-0101-0101-0101-010101010101";
const GUID_B: &str = "02020202-0202-0202-0202-020202020202";

fn dep_with(id: i32, guid: &str) -> String {
    json!({"subject":"dep","version":1,"id":id,"guid":guid,"schema":DEP}).to_string()
}

/// An owner reply may not borrow the identity of the dependency the file was
/// compiled against, even though everything else about it is valid.
#[tokio::test]
async fn an_owner_reply_cannot_reuse_a_dependency_id_or_guid() {
    for (reply, accepted) in [
        (json!({"id":5,"guid":GUID_B,"version":1}), true),
        (json!({"id":3,"guid":GUID_B,"version":1}), false),
        (json!({"id":5,"guid":GUID_A,"version":1}), false),
    ] {
        let server = serve(vec![
            route("GET", LATEST, 200, &dep_with(3, GUID_A)),
            route("GET", "/subjects/dep/versions/1", 200, &dep_with(3, GUID_A)),
            route("POST", "/subjects/s/versions", 200, &reply.to_string()),
        ])
        .await;
        let reg = client(&server);
        let file = prepared(&reg).await;
        let result = reg
            .register_prepared(&Subject::new("s"), &file, false)
            .await;
        assert_eq!(result.is_ok(), accepted, "{reply}: {result:?}");
        if !accepted {
            let err = result.unwrap_err();
            assert!(err.is_writer_error(), "{err}");
        }
    }
}

/// A redirect is another request. It must not bypass either the writer
/// proof check or the lock for the actual DELETE target.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_redirect_cannot_replay_a_stale_writer_or_retarget_a_delete() {
    use kaf_testkit::registry::{response_gate, serve_with};

    let (gate, hold) = response_gate();
    let location = || vec![("Location".into(), "/subjects/other/versions".into())];
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("GET", LATEST | "/subjects/dep/versions/1") => (200, dep(DEP), vec![]),
        ("POST", "/subjects/s/versions") => {
            hold();
            (307, "{}".into(), location())
        }
        ("DELETE", "/subjects/dep/versions/1") => (200, "1".into(), vec![]),
        ("DELETE", "/subjects/s") => (308, "{}".into(), location()),
        _ => (200, r#"{"id":7}"#.into(), vec![]),
    })
    .await;
    let reg = client(&server);
    let file = prepared(&reg).await;
    let writer = reg.clone();
    let request = tokio::spawn(async move {
        writer
            .register_prepared(&Subject::new("s"), &file, false)
            .await
    });
    gate.started().await;
    reg.delete_version(&Subject::new("dep"), Version::Number(1), false)
        .await
        .unwrap();
    gate.release();
    assert!(request.await.unwrap().unwrap_err().is_writer_error());
    assert_eq!(server.recorded.count("POST", "/subjects/s/versions"), 1);
    assert_eq!(server.recorded.count("POST", "/subjects/other/versions"), 0);
    let err = reg
        .delete_subject(&Subject::new("s"), false)
        .await
        .unwrap_err();
    assert_eq!(err.status(), Some(308));
    assert_eq!(
        server.recorded.count("DELETE", "/subjects/other/versions"),
        0
    );
}

fn denied() -> (u16, String, Vec<(String, String)>) {
    (
        403,
        r#"{"error_code":40301,"message":"denied"}"#.into(),
        vec![],
    )
}

/// A file encoder is held to the same dependency identities as a prepared
/// file, also when the registry refuses ID and GUID reads that could expose
/// the collision.
#[tokio::test]
async fn a_file_encoder_cannot_reuse_a_dependency_id_or_guid() {
    use kaf_codec::{Encoder, EncoderOptions};
    use kaf_testkit::registry::serve_with;

    for register in [true, false] {
        for (id, guid, accepted) in [(5, GUID_B, true), (3, GUID_B, false), (5, GUID_A, false)] {
            let reply = if register {
                json!({"id":id,"guid":guid,"version":1}).to_string()
            } else {
                json!({"subject":"s","version":1,"id":id,"guid":guid,"schema":ROOT,
                       "references":[{"name":"D","subject":"dep","version":1}]})
                .to_string()
            };
            let server = serve_with(move |method, path, _, _| match (method, path) {
                ("GET", "/subjects/dep/versions/1") => (200, dep_with(3, GUID_A), vec![]),
                ("POST", "/subjects/s/versions") if register => (200, reply.clone(), vec![]),
                ("POST", "/subjects/s") if !register => (200, reply.clone(), vec![]),
                // No ID or GUID read can contradict the owner.
                ("GET", p) if p.starts_with("/schemas/") => denied(),
                _ => (
                    404,
                    r#"{"error_code":40401,"message":"none"}"#.into(),
                    vec![],
                ),
            })
            .await;
            let reg = client(&server);
            let enc = Encoder::new(reg, EncoderOptions::default());
            let result = enc
                .from_file(
                    "t",
                    &file(1),
                    Some(Subject::new("s")),
                    register,
                    false,
                    None,
                )
                .await;
            assert_eq!(
                result.is_ok(),
                accepted,
                "register={register} id={id} guid={guid}: {:?}",
                result.err()
            );
        }
    }
}

/// The dependency's GUID first becomes known while the owner's registration
/// is in flight (another reader's latest GET). A reply borrowing it is refused;
/// an unrelated GUID is still fine.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dependency_guid_learned_during_the_post_cannot_be_borrowed() {
    use kaf_testkit::registry::{response_gate, serve_with};
    use std::sync::atomic::{AtomicBool, Ordering};

    for (guid, accepted) in [(GUID_B, true), (GUID_A, false)] {
        let (gate, hold) = response_gate();
        let learned = std::sync::Arc::new(AtomicBool::new(false));
        let seen = learned.clone();
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", LATEST) if seen.load(Ordering::SeqCst) => (200, dep_with(3, GUID_A), vec![]),
            ("GET", LATEST | "/subjects/dep/versions/1") => (
                200,
                json!({"subject":"dep","version":1,"id":3,"schema":DEP}).to_string(),
                vec![],
            ),
            ("POST", "/subjects/s/versions") => {
                hold();
                (
                    200,
                    json!({"id":5,"guid":guid,"version":1}).to_string(),
                    vec![],
                )
            }
            _ => (
                404,
                r#"{"error_code":40401,"message":"none"}"#.into(),
                vec![],
            ),
        })
        .await;
        let reg = client(&server);
        let file = prepared(&reg).await;
        let writer = reg.clone();
        let request = tokio::spawn(async move {
            writer
                .register_prepared(&Subject::new("s"), &file, false)
                .await
        });
        gate.started().await;
        learned.store(true, Ordering::SeqCst);
        reg.version(&Subject::new("dep"), Version::Latest, false)
            .await
            .unwrap();
        gate.release();
        let result = request.await.unwrap();
        assert_eq!(result.is_ok(), accepted, "{guid}: {result:?}");
        if let Err(e) = result {
            assert!(e.is_writer_error(), "{e}");
        }
    }
}
