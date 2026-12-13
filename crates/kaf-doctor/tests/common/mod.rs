//! Shared helpers: profiles from YAML and an in-process fake broker that
//! speaks just enough Kafka (ApiVersions, SASL, Metadata) to drive doctor
//! into failure modes the shared test brokers cannot produce.

#![allow(dead_code, reason = "each test file uses a subset")]

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use kaf_core::config::Config;
use kaf_core::profile::{Overrides, Profile};
use kaf_doctor::{Check, Options, Report, Status, Step};
use kafka_protocol::messages::api_versions_response::ApiVersion;
use kafka_protocol::messages::metadata_response::MetadataResponseBroker;
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, BrokerId, MetadataRequest, MetadataResponse,
    ResponseHeader, SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest,
    SaslHandshakeResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes, decode_request_header_from_buffer};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;

pub fn testdata(name: &str) -> String {
    let p: PathBuf = [env!("CARGO_MANIFEST_DIR"), "tests", "testdata", name]
        .iter()
        .collect();
    p.display().to_string()
}

/// A profile for one cluster given as a YAML mapping body.
pub fn profile(cluster_yaml: &str) -> Profile {
    let yaml =
        format!("current-cluster: doctor-test\nclusters:\n- name: doctor-test\n  {cluster_yaml}\n");
    let config = Config::parse(&yaml).expect("test config parses");
    Profile::select(&config, &Overrides::default()).expect("profile")
}

pub fn options() -> Options {
    Options {
        timeout: Duration::from_secs(3),
        probes: false,
        registry: true,
        kafka: true,
        // Never a real Redpanda admin API that happens to run on this machine.
        admin_port: closed_port(),
    }
}

/// A port nothing listens on.
pub fn closed_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    l.local_addr().expect("addr").port()
}

/// A fake Redpanda admin API answering `GET /v1/node_config` with the given
/// node ID and advertised Kafka address.
pub async fn fake_admin(node_id: i32, host: &str, kafka_port: u16) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let body = format!(
        r#"{{"advertised_kafka_api":[{{"name":"PLAINTEXT","address":"{host}","port":{kafka_port}}}],"kafka_api":[{{"name":"PLAINTEXT","address":"0.0.0.0","port":{kafka_port}}}],"node_id":{node_id}}}"#
    );
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = listener.accept().await {
            let body = body.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let _ = tcp.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nServer: Seastar httpd\r\n\r\n{body}",
                    body.len()
                );
                let _ = tcp.write_all(resp.as_bytes()).await;
            });
        }
    });
    port
}

pub async fn diagnose(cluster_yaml: &str) -> Report {
    kaf_doctor::diagnose(&profile(cluster_yaml), &options(), &mut ()).await
}

/// Checks only the registry of a cluster (no Kafka needed).
pub async fn diagnose_registry(cluster_yaml: &str) -> Report {
    let options = Options {
        kafka: false,
        ..options()
    };
    kaf_doctor::diagnose(&profile(cluster_yaml), &options, &mut ()).await
}

pub fn step(report: &Report, check: Check) -> &Step {
    report
        .steps
        .iter()
        .find(|s| s.check == check)
        .unwrap_or_else(|| panic!("no {check:?} step in {:#?}", report.steps))
}

pub fn last(report: &Report) -> &Step {
    report.steps.last().expect("at least one step")
}

pub fn hint(step: &Step) -> &str {
    step.hint
        .as_deref()
        .unwrap_or_else(|| panic!("no hint on {step:#?}"))
}

/// Asserts `check` failed, was the last step (doctor stopped), and returns it.
pub fn failed_at(report: &Report, check: Check) -> &Step {
    let s = last(report);
    assert_eq!(
        s.check, check,
        "stopped at the wrong step: {:#?}",
        report.steps
    );
    assert_eq!(s.status, Status::Fail, "{s:#?}");
    assert_eq!(report.status, Status::Fail);
    s
}

#[derive(Clone)]
pub struct Fake {
    /// Serve TLS with tests/testdata/server.pem (CN=localhost).
    pub tls: bool,
    /// Enabled SASL mechanisms; `None` = plaintext listener.
    pub sasl: Option<Vec<&'static str>>,
    /// Address advertised in Metadata; `None` = the fake's own address.
    pub advertise: Option<(String, i32)>,
    /// Cluster ID in Metadata responses.
    pub cluster_id: &'static str,
    /// API key, minimum and maximum versions sent in ApiVersions responses.
    pub apis: Vec<(ApiKey, i16, i16)>,
    /// Also advertise Redpanda's vendor API key 15000 in ApiVersions.
    pub vendor_key: bool,
}

pub const USER: &str = "doctor-user";
pub const PASSWORD: &str = "doctor-s3cret";

impl Fake {
    pub fn plain() -> Self {
        Self {
            tls: false,
            sasl: None,
            advertise: None,
            cluster_id: "doctor-fake",
            apis: vec![
                (ApiKey::Fetch, 4, 13),
                (ApiKey::Metadata, 1, 12),
                (ApiKey::SaslHandshake, 0, 1),
                (ApiKey::ApiVersions, 0, 3),
                (ApiKey::SaslAuthenticate, 0, 2),
            ],
            vendor_key: false,
        }
    }

    /// Starts the broker; it runs until the test's runtime shuts down.
    pub async fn start(self) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let acceptor = self.tls.then(tls_acceptor);
        let fake = Arc::new(self);
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let fake = fake.clone();
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    match acceptor {
                        Some(a) => {
                            if let Ok(tls) = a.accept(tcp).await {
                                serve(fake, addr, tls).await;
                            }
                        }
                        None => serve(fake, addr, tcp).await,
                    }
                });
            }
        });
        addr
    }
}

fn tls_acceptor() -> tokio_rustls::TlsAcceptor {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(testdata("server.pem"))
        .expect("server.pem")
        .collect::<Result<_, _>>()
        .expect("certs");
    let key = PrivateKeyDer::from_pem_file(testdata("server-key.pem")).expect("key");
    #[allow(deprecated, reason = "same provider as the crate")]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .expect("server config");
    tokio_rustls::TlsAcceptor::from(Arc::new(config))
}

async fn serve<S: AsyncRead + AsyncWrite + Unpin>(fake: Arc<Fake>, addr: SocketAddr, mut io: S) {
    let mut authenticated = fake.sasl.is_none();
    let mut mechanism = String::new();
    loop {
        let Ok(len) = io.read_i32().await else { return };
        let mut buf = vec![0u8; len.max(0) as usize];
        if io.read_exact(&mut buf).await.is_err() {
            return;
        }
        let mut buf = Bytes::from(buf);
        let Ok(header) = decode_request_header_from_buffer(&mut buf) else {
            return;
        };
        let version = header.request_api_version;
        let Ok(key) = ApiKey::try_from(header.request_api_key) else {
            return;
        };
        let mut body = BytesMut::new();
        let encoded = match key {
            ApiKey::ApiVersions => {
                let _ = ApiVersionsRequest::decode(&mut buf, version);
                let range = |k: ApiKey, min, max| {
                    ApiVersion::default()
                        .with_api_key(k as i16)
                        .with_min_version(min)
                        .with_max_version(max)
                };
                let vendor = fake.vendor_key.then(|| {
                    ApiVersion::default()
                        .with_api_key(15000)
                        .with_min_version(0)
                        .with_max_version(0)
                });
                ApiVersionsResponse::default()
                    .with_api_keys(
                        fake.apis
                            .iter()
                            .map(|&(key, min, max)| range(key, min, max))
                            .chain(vendor)
                            .collect(),
                    )
                    .encode(&mut body, version)
            }
            ApiKey::SaslHandshake => {
                let req = SaslHandshakeRequest::decode(&mut buf, version).expect("handshake");
                let (code, mechs) = match &fake.sasl {
                    None => (34, Vec::new()),
                    Some(m) => {
                        let ok = m.iter().any(|x| *x == req.mechanism.as_str());
                        mechanism = req.mechanism.to_string();
                        (if ok { 0 } else { 33 }, m.clone())
                    }
                };
                SaslHandshakeResponse::default()
                    .with_error_code(code)
                    .with_mechanisms(mechs.into_iter().map(StrBytes::from_static_str).collect())
                    .encode(&mut body, version)
            }
            ApiKey::SaslAuthenticate => {
                let req = SaslAuthenticateRequest::decode(&mut buf, version).expect("auth");
                let expected = format!("\0{USER}\0{PASSWORD}");
                let ok = mechanism == "PLAIN" && req.auth_bytes.as_ref() == expected.as_bytes();
                authenticated = ok;
                let resp = if ok {
                    SaslAuthenticateResponse::default()
                } else {
                    SaslAuthenticateResponse::default()
                        .with_error_code(58)
                        .with_error_message(Some(StrBytes::from_static_str(
                            "Authentication failed: Invalid username or password",
                        )))
                };
                resp.encode(&mut body, version)
            }
            ApiKey::Metadata => {
                if !authenticated {
                    // What Kafka does with requests before SASL authentication.
                    return;
                }
                let _ = MetadataRequest::decode(&mut buf, version);
                let (host, port) = fake
                    .advertise
                    .clone()
                    .unwrap_or_else(|| ("localhost".to_string(), i32::from(addr.port())));
                MetadataResponse::default()
                    .with_cluster_id(Some(StrBytes::from_static_str(fake.cluster_id)))
                    .with_controller_id(BrokerId(1))
                    .with_brokers(vec![
                        MetadataResponseBroker::default()
                            .with_node_id(BrokerId(1))
                            .with_host(StrBytes::from_string(host))
                            .with_port(port),
                    ])
                    .encode(&mut body, version)
            }
            _ => return,
        };
        if encoded.is_err() {
            return;
        }
        let mut frame = BytesMut::new();
        let rh = ResponseHeader::default().with_correlation_id(header.correlation_id);
        if rh
            .encode(&mut frame, key.response_header_version(version))
            .is_err()
        {
            return;
        }
        frame.extend_from_slice(&body);
        let mut out = BytesMut::with_capacity(frame.len() + 4);
        out.put_i32(frame.len() as i32);
        out.extend_from_slice(&frame);
        if io.write_all(&out).await.is_err() || io.flush().await.is_err() {
            return;
        }
        let _ = buf.remaining();
    }
}
