//! Schema Registry checks: an in-process HTTP mock for failure modes, plus the
//! Redpanda registry when `KAF_TEST_REGISTRY_URL` (e.g. http://localhost:18081)
//! is set.

mod common;

use std::sync::Arc;

use common::*;
use kaf_doctor::{Check, Status, StepData};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// A canned HTTP server: `handler(method_path, authorization) -> (status, body)`.
async fn mock<F>(handler: F) -> String
where
    F: Fn(&str, Option<&str>) -> (u16, String) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handler = Arc::new(handler);
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let handler = handler.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let Ok(n) = tcp.read(&mut buf).await else {
                    return;
                };
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                let line = req.lines().next().unwrap_or_default();
                let mut parts = line.split(' ');
                let (method, path) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
                let path = path.split('?').next().unwrap_or_default();
                let auth = req.lines().find_map(|l| {
                    l.strip_prefix("authorization: ")
                        .or(l.strip_prefix("Authorization: "))
                });
                let (status, body) = handler(&format!("{method} {path}"), auth);
                let resp = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/vnd.schemaregistry.v1+json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tcp.write_all(resp.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}")
}

async fn check(url: &str, extra: &str) -> kaf_doctor::Report {
    diagnose_registry(&format!(
        "brokers: [localhost:9092]\n  schema-registry-url: '{url}'{extra}"
    ))
    .await
}

fn ok_registry(path: &str, _auth: Option<&str>) -> (u16, String) {
    match path {
        "GET /mode" => (200, r#"{"mode":"READWRITE"}"#.into()),
        "GET /subjects" => (200, r#"["a-value","b-value"]"#.into()),
        "GET /contexts" => (200, r#"[".",".prod"]"#.into()),
        "GET /schemas/types" => (200, r#"["JSON","PROTOBUF","AVRO"]"#.into()),
        p if p.starts_with("GET /schemas/guids/") => (
            404,
            r#"{"error_code":40403,"message":"Schema not found"}"#.into(),
        ),
        _ => (
            404,
            r#"{"error_code":404,"message":"HTTP 404 Not Found"}"#.into(),
        ),
    }
}

fn info(r: &kaf_doctor::Report) -> &kaf_doctor::RegistryInfo {
    match &step(r, Check::Registry).data {
        Some(StepData::Registry(i)) => i,
        other => panic!("no registry data: {other:?}"),
    }
}

#[tokio::test]
async fn no_registry_configured_adds_no_steps() {
    let r = diagnose_registry("brokers: [localhost:9092]").await;
    assert!(
        r.steps.iter().all(|s| s.check == Check::Config),
        "{:#?}",
        r.steps
    );
}

#[tokio::test]
async fn healthy_registry_with_guids_and_contexts() {
    let url = mock(|p, a| {
        // Confluent-style: GUID endpoint exists (unknown GUID = 40403).
        let _ = a;
        ok_registry(p, None)
    })
    .await;
    let r = check(&url, "").await;
    assert_eq!(r.status, Status::Ok, "{:#?}", r.steps);
    assert_eq!(step(&r, Check::RegistryNet).status, Status::Ok);
    let i = info(&r);
    assert_eq!(i.mode.as_deref(), Some("READWRITE"));
    assert_eq!(i.subjects, Some(2));
    assert_eq!(
        i.contexts.as_deref(),
        Some(&[".".to_string(), ".prod".to_string()][..])
    );
    assert_eq!(i.guid_support, Some(true));
    assert_eq!(i.schema_types, ["JSON", "PROTOBUF", "AVRO"]);
    assert!(
        step(&r, Check::Registry)
            .summary
            .contains("GUIDs supported")
    );
}

#[tokio::test]
async fn registry_without_guid_endpoint_or_contexts() {
    let url = mock(|p, _| match p {
        "GET /mode" => (200, r#"{"mode":"READWRITE"}"#.into()),
        "GET /subjects" => (200, "[]".into()),
        "GET /schemas/types" => (200, r#"["AVRO"]"#.into()),
        _ => (404, "404 page not found".into()),
    })
    .await;
    let r = check(&url, "").await;
    assert_eq!(r.status, Status::Ok, "{:#?}", r.steps);
    let i = info(&r);
    assert_eq!(i.guid_support, Some(false));
    assert_eq!(i.contexts, None);
    let s = step(&r, Check::Registry);
    assert!(s.summary.contains("no GUID support"), "{s:#?}");
    assert!(
        s.details
            .iter()
            .any(|d| d.contains("Confluent Platform 8+")),
        "{s:#?}"
    );
}

#[tokio::test]
async fn unknown_context_is_a_warning() {
    let url = mock(|p, _| ok_registry(p, None)).await;
    let r = check(&url, "\n  schema-registry: {context: staging}").await;
    let s = step(&r, Check::Registry);
    assert_eq!(s.status, Status::Warn, "{s:#?}");
    assert!(
        hint(s).contains("\".staging\" does not exist") || hint(s).contains("does not exist"),
        "{s:#?}"
    );
}

/// Audit F63: a registry without the contexts endpoint (404) warns about a
/// configured context; a failed request (403) must not claim "no contexts".
#[tokio::test]
async fn contexts_404_warns_but_a_failed_request_does_not() {
    let extra = "\n  schema-registry: {context: staging}";
    let url = mock(|p, _| match p {
        "GET /contexts" => (
            404,
            r#"{"error_code":404,"message":"HTTP 404 Not Found"}"#.into(),
        ),
        _ => ok_registry(p, None),
    })
    .await;
    let r = check(&url, extra).await;
    let s = step(&r, Check::Registry);
    assert_eq!(s.status, Status::Warn, "{s:#?}");
    assert!(hint(s).contains("has no contexts"), "{s:#?}");

    let url = mock(|p, _| match p {
        "GET /contexts" => (403, r#"{"error_code":40301,"message":"Forbidden"}"#.into()),
        _ => ok_registry(p, None),
    })
    .await;
    let r = check(&url, extra).await;
    let s = step(&r, Check::Registry);
    assert_eq!(s.status, Status::Ok, "{s:#?}");
    assert!(s.hint.is_none(), "{s:#?}");
    assert!(
        s.details.iter().any(|d| d.contains("cannot list contexts")),
        "{s:#?}"
    );
}

#[tokio::test]
async fn missing_credentials() {
    let url = mock(|p, a| match a {
        Some(_) => ok_registry(p, a),
        None => (
            401,
            r#"{"error_code":40101,"message":"Unauthorized"}"#.into(),
        ),
    })
    .await;
    let r = check(&url, "").await;
    let s = failed_at(&r, Check::Registry);
    assert!(hint(s).contains("requires authentication"), "{s:#?}");
    assert!(s.summary.contains("HTTP 401"), "{s:#?}");
}

#[tokio::test]
async fn wrong_and_right_credentials() {
    // base64("doctor-user:doctor-s3cret")
    let ok = "Basic ZG9jdG9yLXVzZXI6ZG9jdG9yLXMzY3JldA==";
    let url = mock(move |p, a| {
        if a == Some(ok) {
            ok_registry(p, a)
        } else {
            (
                401,
                r#"{"error_code":40101,"message":"Unauthorized"}"#.into(),
            )
        }
    })
    .await;
    let creds = |pw: &str| {
        format!("\n  schema-registry-credentials: {{username: {USER}, password: '{pw}'}}")
    };
    let r = check(&url, &creds("wrong")).await;
    let s = failed_at(&r, Check::Registry);
    assert!(hint(s).contains("rejected the credentials"), "{s:#?}");

    let r = check(&url, &creds(PASSWORD)).await;
    assert_eq!(r.status, Status::Ok, "{:#?}", r.steps);
    let i = info(&r);
    assert_eq!(i.auth, format!("basic ({USER})"));
    let json = serde_json::to_string(&r).expect("json");
    assert!(!json.contains(PASSWORD), "{json}");
}

#[tokio::test]
async fn forbidden() {
    let url = mock(|_, _| (403, r#"{"error_code":40301,"message":"Forbidden"}"#.into())).await;
    let r = check(&url, "").await;
    assert!(hint(failed_at(&r, Check::Registry)).contains("not allowed"));
}

#[tokio::test]
async fn something_that_is_not_a_registry() {
    let url = mock(|_, _| (404, "<html>nope</html>".into())).await;
    let r = check(&url, "").await;
    let s = failed_at(&r, Check::Registry);
    assert!(
        hint(s).contains("does not look like a Schema Registry"),
        "{s:#?}"
    );
}

#[tokio::test]
async fn unhealthy_registry() {
    let url = mock(|_, _| (503, r#"{"error_code":50003,"message":"down"}"#.into())).await;
    let r = check(&url, "").await;
    assert!(hint(failed_at(&r, Check::Registry)).contains("HTTP 503"));
}

#[tokio::test]
async fn closed_registry_port() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        l.local_addr().expect("addr").port()
    };
    let r = check(&format!("http://127.0.0.1:{port}"), "").await;
    let s = failed_at(&r, Check::RegistryNet);
    assert!(hint(s).contains("Is the registry running"), "{s:#?}");
}

#[tokio::test]
async fn unresolvable_registry_host() {
    let r = check("http://doctor-nosuchhost.invalid:8081", "").await;
    let s = failed_at(&r, Check::RegistryNet);
    assert!(hint(s).contains("nslookup"), "{s:#?}");
}

#[tokio::test]
async fn https_against_a_plain_http_port() {
    let url = mock(|p, _| ok_registry(p, None)).await;
    let url = url
        .replace("http://", "https://")
        .replace("127.0.0.1", "localhost");
    let r = check(&url, "\n  schema-registry: {tls: {insecure: true}}").await;
    let s = failed_at(&r, Check::RegistryNet);
    assert!(hint(s).contains("http:// schema-registry-url"), "{s:#?}");
}

#[tokio::test]
async fn invalid_registry_settings_are_a_check_failure() {
    let r = check(
        "http://localhost:8081",
        "\n  schema-registry: {auth: bearer}",
    )
    .await;
    let s = failed_at(&r, Check::Registry);
    assert!(s.summary.contains("bearer needs"), "{s:#?}");
}

#[tokio::test]
async fn registry_checks_can_be_disabled() {
    let url = mock(|p, _| ok_registry(p, None)).await;
    let options = kaf_doctor::Options {
        kafka: false,
        registry: false,
        ..options()
    };
    let p = profile(&format!(
        "brokers: [localhost:9092]\n  schema-registry-url: '{url}'"
    ));
    let r = kaf_doctor::diagnose(&p, &options, &mut ()).await;
    assert!(r.steps.iter().all(|s| s.check == Check::Config));
}

/// Through a `via` tunnel the raw checks are skipped and the API check goes
/// through the proxy. The tunnel's SOCKS5 password must not leak.
#[tokio::test]
async fn registry_through_a_tunnel() {
    use kaf_tunnel::{DirectDialer, ProxyCredentials, Tunnel};
    let url = mock(|p, _| ok_registry(p, None)).await;
    let creds = ProxyCredentials {
        username: "kaf".into(),
        password: "doctor-proxy-s3cret".into(),
    };
    let tunnel = Tunnel::start_with(std::sync::Arc::new(DirectDialer), creds)
        .await
        .expect("tunnel");
    // Only the proxy can resolve this name.
    let url = url.replace("127.0.0.1", "localhost");
    let r = diagnose_registry(&format!(
        "brokers: [localhost:9092]\n  via: 'socks5://kaf:doctor-proxy-s3cret@{}'\n  schema-registry-url: '{url}'",
        tunnel.address()
    ))
    .await;
    assert_eq!(r.status, Status::Ok, "{:#?}", r.steps);
    assert_eq!(step(&r, Check::RegistryNet).status, Status::Skip);
    assert_eq!(info(&r).subjects, Some(2));
    let json = serde_json::to_string(&r).expect("json");
    assert!(!json.contains("doctor-proxy-s3cret"), "{json}");
}

/// The registry that ships with the local Redpanda (`docker compose --profile redpanda up -d`).
#[tokio::test]
async fn redpanda_registry() {
    let Ok(url) = std::env::var("KAF_TEST_REGISTRY_URL") else {
        eprintln!("KAF_TEST_REGISTRY_URL not set; skipping");
        return;
    };
    let r = check(&url, "").await;
    assert_eq!(r.status, Status::Ok, "{:#?}", r.steps);
    let i = info(&r);
    assert!(i.mode.is_some(), "{i:#?}");
    assert!(!i.schema_types.is_empty(), "{i:#?}");
}
