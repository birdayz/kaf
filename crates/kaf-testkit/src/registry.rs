//! Loopback HTTP/1.1 registry for recorded contracts and fault injection.

mod gate;
pub use gate::{ResponseGate, response_gate, with_manual_time};

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket};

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

impl Recorded {
    /// Number of requests with this exact method and target (including query).
    pub fn count(&self, method: &str, target: &str) -> usize {
        let requests = self.requests.lock().unwrap();
        requests
            .iter()
            .filter(|request| method_and_target(request) == (method, target))
            .count()
    }
}

fn method_and_target(request: &str) -> (&str, &str) {
    let mut parts = request.lines().next().unwrap_or_default().split(' ');
    (
        parts.next().unwrap_or_default(),
        parts.next().unwrap_or_default(),
    )
}

const FAULT: &str = "x-kaf-fault";

fn fault(kind: &str, status: u16, body: &str) -> Response {
    (status, body.into(), vec![(FAULT.into(), kind.into())])
}

/// The request was received; the connection closes without any reply.
pub fn drop_reply() -> Response {
    fault("drop", 200, "")
}

/// The request was received; the connection stays open and silent.
pub fn stall_reply() -> Response {
    fault("stall", 200, "")
}

/// Complete headers with this status, then the connection closes before the
/// advertised body has arrived.
pub fn truncated_reply(status: u16, body: &str) -> Response {
    fault("truncate", status, body)
}

/// Complete headers (status and an advertised body), then silence: the body
/// never arrives and the connection stays open.
pub fn stalled_body_reply(status: u16, body: &str) -> Response {
    fault("stall-body", status, body)
}

pub struct Mock {
    pub url: String,
    pub recorded: Recorded,
    /// Keeps the port of a connection-limited mock bound after its listener
    /// closes, so connections are refused instead of reaching another
    /// test's server that was given the same port.
    _reserved: Arc<Mutex<Option<TcpSocket>>>,
}

/// Fault injection: match the method and path, ignoring query and body.
/// Queued responses are used once each; the last response stays.
pub async fn serve(routes: Vec<Route>) -> Mock {
    let routes = Mutex::new(routes);
    serve_with(move |method, target, _, _| {
        let path = target.split('?').next().unwrap_or_default();
        let mut routes = routes.lock().unwrap();
        match routes
            .iter_mut()
            .find(|r| r.method == method && r.path == path)
        {
            Some(r) if r.responses.len() > 1 => r.responses.pop_front().unwrap(),
            Some(r) => r.responses.front().cloned().unwrap(),
            None => (
                404,
                r#"{"error_code":404,"message":"HTTP 404 Not Found"}"#.to_string(),
                vec![],
            ),
        }
    })
    .await
}

/// Contract tests can match all four parts: method, target (including
/// query), raw request head, and body. Each call handles one HTTP request.
pub async fn serve_with(
    respond: impl Fn(&str, &str, &str, &str) -> Response + Send + Sync + 'static,
) -> Mock {
    serve_with_connection_limit(usize::MAX, respond).await
}

/// Like [`serve_with`], but stop listening before responding on the last
/// allowed connection. Reply with `Connection: close` to force one request
/// per connection and a connection refusal after the final response.
pub async fn serve_with_connection_limit(
    limit: usize,
    respond: impl Fn(&str, &str, &str, &str) -> Response + Send + Sync + 'static,
) -> Mock {
    listen(limit, move |m, p, h, b| {
        std::future::ready(respond(m, p, h, b))
    })
    .await
}

/// Like [`serve_with`], but a handler may await a test signal without
/// blocking other requests on a single-threaded runtime.
pub async fn serve_async<F: Future<Output = Response> + Send>(
    respond: impl Fn(&str, &str, &str, &str) -> F + Send + Sync + 'static,
) -> Mock {
    listen(usize::MAX, respond).await
}

/// A bound, non-listening socket on `addr`. Linux refuses connections to it
/// with a reset; macOS lets them time out instead, so elsewhere the port is
/// only released.
#[cfg(target_os = "linux")]
fn reservation(addr: std::net::SocketAddr) -> Option<TcpSocket> {
    let socket = TcpSocket::new_v4().ok()?;
    socket.set_reuseaddr(true).ok()?;
    socket.bind(addr).ok()?;
    Some(socket)
}

#[cfg(not(target_os = "linux"))]
fn reservation(_: std::net::SocketAddr) -> Option<TcpSocket> {
    None
}

async fn listen<F: Future<Output = Response> + Send>(
    limit: usize,
    respond: impl Fn(&str, &str, &str, &str) -> F + Send + Sync + 'static,
) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let respond = Arc::new(respond);
    let recorded = Recorded::default();
    let rec = recorded.clone();
    let reserved = Arc::new(Mutex::new(None));
    let reserve = reserved.clone();
    tokio::spawn(async move {
        let mut listener = Some(listener);
        for accepted in 1..=limit {
            let Ok((mut sock, _)) = listener.as_ref().unwrap().accept().await else {
                return;
            };
            if accepted == limit {
                let addr = listener.take().unwrap().local_addr().unwrap();
                *reserve.lock().unwrap() = reservation(addr);
            }
            let respond = respond.clone();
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
                    let (method, target) = method_and_target(&head);
                    rec.requests.lock().unwrap().push(format!("{head}{body}"));
                    let (status, resp, headers) = respond(method, target, &head, &body).await;
                    let injected = headers
                        .iter()
                        .find(|(k, _)| k == FAULT)
                        .map(|(_, v)| v.clone());
                    match injected.as_deref() {
                        Some("drop") => return,
                        Some("stall") => std::future::pending::<()>().await,
                        Some("stall-body") => {
                            let head = format!(
                                "HTTP/1.1 {status} X\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\nContent-Length: {}\r\n\r\n",
                                resp.len() + 64
                            );
                            let _ = sock.write_all(head.as_bytes()).await;
                            std::future::pending::<()>().await
                        }
                        Some("truncate") => {
                            let out = format!(
                                "HTTP/1.1 {status} X\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\nContent-Length: {}\r\n\r\n{}",
                                resp.len() + 64,
                                resp
                            );
                            let _ = sock.write_all(out.as_bytes()).await;
                            return;
                        }
                        _ => {}
                    }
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
    Mock {
        url,
        recorded,
        _reserved: reserved,
    }
}

pub fn route(method: &'static str, path: &str, status: u16, body: &str) -> Route {
    Route {
        method,
        path: path.to_string(),
        responses: VecDeque::from([(status, body.to_string(), vec![])]),
    }
}

#[cfg(test)]
#[tokio::test]
async fn counts_match_the_exact_method_and_target() {
    use reqwest::Method;

    let server = serve_with(|_, _, _, _| (200, "{}".into(), vec![])).await;
    let client = reqwest::Client::new();
    for (method, target) in [
        (Method::GET, "/subjects/a"),
        (Method::POST, "/subjects/a"),
        (Method::GET, "/subjects/a?deleted=true"),
        (Method::GET, "/subjects/abc"),
        (Method::GET, "/subjects/a"),
    ] {
        client
            .request(method, format!("{}{target}", server.url))
            .send()
            .await
            .unwrap();
    }
    let calls = &server.recorded;
    assert_eq!(calls.count("GET", "/subjects/a"), 2);
    assert_eq!(calls.count("GET", "/subjects/a?deleted=true"), 1);
    assert_eq!(calls.count("POST", "/subjects/a"), 1);
    assert_eq!(calls.count("POST", "/subjects/a?deleted=true"), 0);
}
