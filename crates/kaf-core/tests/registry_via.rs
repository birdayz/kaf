//! The Schema Registry client reaches registries through the cluster's tunnel
//! (RFC 0007): a SOCKS5 listener whose dialer maps in-cluster host names to a
//! local mock registry. No Kubernetes needed.

use std::sync::{Arc, Mutex};

use kaf_core::config::Config;
use kaf_core::profile::{Overrides, Profile};
use kaf_core::via;
use kaf_tunnel::{BoxStream, DialError, DialFuture, Dialer, ProxyCredentials, Tunnel};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A registry that answers every request with the same subject list.
async fn mock_registry() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let mut got = 0;
                while !buf[..got].windows(4).any(|w| w == b"\r\n\r\n") {
                    match s.read(&mut buf[got..]).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => got += n,
                    }
                }
                let body = r#"["orders-value","payments-value"]"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
    port
}

/// Sends every connection to the mock and remembers what was asked for.
struct Mapping {
    target_port: u16,
    seen: Arc<Mutex<Vec<String>>>,
}

impl Dialer for Mapping {
    fn dial<'a>(&'a self, host: &'a str, port: u16) -> DialFuture<'a> {
        Box::pin(async move {
            if let Ok(mut s) = self.seen.lock() {
                s.push(format!("{host}:{port}"));
            }
            if !host.ends_with(".svc") {
                return Err(DialError::unreachable(format!(
                    "{host} is not in the cluster"
                )));
            }
            let s = TcpStream::connect(("127.0.0.1", self.target_port))
                .await
                .map_err(|e| DialError::general(e.to_string()))?;
            Ok(Box::new(s) as BoxStream)
        })
    }

    fn describe(&self) -> String {
        "test mapping".into()
    }
}

#[tokio::test]
async fn registry_requests_go_through_the_tunnel_with_the_original_host_name() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let creds = ProxyCredentials {
        username: "kaf".into(),
        password: "pw".into(),
    };
    let tunnel = Tunnel::start_with(
        Arc::new(Mapping {
            target_port: mock_registry().await,
            seen: seen.clone(),
        }),
        creds,
    )
    .await
    .unwrap();

    let yaml = format!(
        "current-cluster: a\nclusters:\n- name: a\n  brokers: [kafka-0.kafka.ns.svc:9092]\n  via: 'socks5://kaf:pw@{}'\n  schema-registry-url: http://schema-registry.ns.svc:8081\n",
        tunnel.address()
    );
    let profile = Profile::select(&Config::parse(&yaml).unwrap(), &Overrides::default()).unwrap();
    let route = via::start_lazy(&profile.via().unwrap().unwrap()).unwrap();
    let reg = profile.schema_registry_via(Some(&route)).unwrap().unwrap();
    assert_eq!(
        reg.subjects(None, false).await.unwrap(),
        ["orders-value", "payments-value"]
    );
    assert_eq!(*seen.lock().unwrap(), ["schema-registry.ns.svc:8081"]);

    // Without the route the host name cannot be resolved here at all.
    let direct = profile.schema_registry().unwrap().unwrap();
    assert!(direct.subjects(None, false).await.is_err());
}

#[tokio::test]
async fn tunnel_failures_reach_the_user() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let creds = ProxyCredentials::random();
    let (user, pass) = (creds.username.clone(), creds.password.clone());
    let tunnel = Tunnel::start_with(
        Arc::new(Mapping {
            target_port: 1,
            seen,
        }),
        creds,
    )
    .await
    .unwrap();
    let yaml = format!(
        "current-cluster: a\nclusters:\n- name: a\n  brokers: [x:9092]\n  via: 'socks5://{user}:{pass}@{}'\n  schema-registry-url: http://registry.example.com:8081\n",
        tunnel.address()
    );
    let profile = Profile::select(&Config::parse(&yaml).unwrap(), &Overrides::default()).unwrap();
    let route = via::start_lazy(&profile.via().unwrap().unwrap()).unwrap();
    let reg = profile.schema_registry_via(Some(&route)).unwrap().unwrap();
    let err = reg.subjects(None, false).await.unwrap_err().to_string();
    assert!(err.contains("registry.example.com"), "{err}");
    assert!(
        tunnel.last_error().unwrap().contains("not in the cluster"),
        "{:?}",
        tunnel.last_error()
    );
}
