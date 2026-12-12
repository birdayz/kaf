//! A minimal HTTP/1.1 server for registry tests that need Confluent-only
//! behavior (GUIDs) or failure injection, without a Confluent container.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// A canned response: status, body. Routes are matched by "METHOD /path"
/// prefix; queued responses for a route are used once each, the last one stays.
/// Status, body and extra headers of one response.
pub type Response = (u16, String, Vec<(String, String)>);

#[derive(Clone)]
pub struct Route {
    pub method: &'static str,
    pub path: String,
    pub responses: VecDeque<Response>,
}

#[derive(Clone, Default)]
pub struct Recorded {
    pub requests: Arc<Mutex<Vec<String>>>,
}

pub struct Mock {
    pub url: String,
    pub recorded: Recorded,
}

pub async fn serve(routes: Vec<Route>) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let routes = Arc::new(Mutex::new(routes));
    let recorded = Recorded::default();
    let rec = recorded.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let routes = routes.clone();
            let rec = rec.clone();
            tokio::spawn(async move {
                loop {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    // Read headers (and a body by Content-Length).
                    let head_end = loop {
                        let n = match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break p + 4;
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
                    let len = head
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    while buf.len() < head_end + len {
                        let n = match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    let body = String::from_utf8_lossy(&buf[head_end..head_end + len]).to_string();
                    let first = head.lines().next().unwrap_or_default().to_string();
                    let mut parts = first.split(' ');
                    let method = parts.next().unwrap_or_default().to_string();
                    let target = parts.next().unwrap_or_default().to_string();
                    rec.requests.lock().unwrap().push(format!("{head}{body}"));
                    let path = target.split('?').next().unwrap_or_default().to_string();
                    let (status, resp, headers) = {
                        let mut routes = routes.lock().unwrap();
                        match routes
                            .iter_mut()
                            .find(|r| r.method == method && path == r.path)
                        {
                            Some(r) if r.responses.len() > 1 => r.responses.pop_front().unwrap(),
                            Some(r) => r.responses.front().cloned().unwrap(),
                            None => (
                                404,
                                r#"{"error_code":404,"message":"HTTP 404 Not Found"}"#.to_string(),
                                vec![],
                            ),
                        }
                    };
                    let mut out = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\nContent-Length: {}\r\n",
                        resp.len()
                    );
                    for (k, v) in headers {
                        out.push_str(&format!("{k}: {v}\r\n"));
                    }
                    out.push_str("\r\n");
                    out.push_str(&resp);
                    if sock.write_all(out.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    Mock { url, recorded }
}

pub fn route(method: &'static str, path: &str, status: u16, body: &str) -> Route {
    Route {
        method,
        path: path.to_string(),
        responses: VecDeque::from([(status, body.to_string(), vec![])]),
    }
}
