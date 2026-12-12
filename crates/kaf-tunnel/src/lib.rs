//! In-process tunneling for kaf's broker connections (RFC 0007).
//!
//! kaf's Kafka client connects through a SOCKS5 proxy and passes the *broker
//! hostname* to it. [`Tunnel`] is that proxy: a SOCKS5 listener on
//! `127.0.0.1:<random>` inside the kaf process that hands every `CONNECT
//! host:port` to a pluggable [`Dialer`]: direct TCP ([`DirectDialer`]), the
//! system `ssh` binary ([`SshDialer`]) or a Kubernetes port-forward (in
//! `kaf-k8s`). Because the client still connects to the original hostname, TLS
//! hostname verification and SNI work unchanged.

mod socks;
mod ssh;

use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::task::{JoinHandle, JoinSet};

pub use ssh::{SshDialer, SshTarget};

/// A bidirectional byte stream produced by a [`Dialer`].
pub trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

pub type BoxStream = Box<dyn Stream>;
pub type DialFuture<'a> = Pin<Box<dyn Future<Output = Result<BoxStream, DialError>> + Send + 'a>>;
pub type RouteFuture<'a> = Pin<Box<dyn Future<Output = Result<String, DialError>> + Send + 'a>>;
pub type ReadyFuture<'a> = Pin<Box<dyn Future<Output = Result<(), DialError>> + Send + 'a>>;

/// Opens connections to `host:port` on behalf of the tunnel.
pub trait Dialer: Send + Sync + 'static {
    /// Connects to `host:port`. The error message is shown to the user, so it
    /// should name the address and what was tried.
    fn dial<'a>(&'a self, host: &'a str, port: u16) -> DialFuture<'a>;

    /// Short description of the connection path, e.g. `ssh via bastion`.
    fn describe(&self) -> String;

    /// Prepares the dialer (e.g. loads credentials) so setup errors surface
    /// before the first connection. Dialers needing nothing return `Ok`.
    fn ready(&self) -> ReadyFuture<'_> {
        Box::pin(async { Ok(()) })
    }

    /// Where a connection to `host:port` would go, without connecting,
    /// e.g. `pod kafka/my-cluster-kafka-0:9092` (for `kaf doctor`).
    fn route<'a>(&'a self, host: &'a str, port: u16) -> RouteFuture<'a> {
        Box::pin(async move { Ok(format!("{host}:{port} via {}", self.describe())) })
    }
}

/// Why a dial failed; mapped to the SOCKS5 reply code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DialErrorKind {
    /// The address does not map to anything reachable (SOCKS5 0x04).
    HostUnreachable,
    /// The target refused the connection (SOCKS5 0x05).
    ConnectionRefused,
    /// Permission denied, e.g. by Kubernetes RBAC (SOCKS5 0x02).
    NotAllowed,
    /// Anything else (SOCKS5 0x01).
    General,
}

#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct DialError {
    pub kind: DialErrorKind,
    pub message: String,
}

impl DialError {
    pub fn new(kind: DialErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn unreachable(message: impl Into<String>) -> Self {
        Self::new(DialErrorKind::HostUnreachable, message)
    }

    pub fn general(message: impl Into<String>) -> Self {
        Self::new(DialErrorKind::General, message)
    }

    fn from_io(host: &str, port: u16, e: &io::Error) -> Self {
        let kind = match e.kind() {
            io::ErrorKind::ConnectionRefused => DialErrorKind::ConnectionRefused,
            io::ErrorKind::NotFound | io::ErrorKind::HostUnreachable => {
                DialErrorKind::HostUnreachable
            }
            io::ErrorKind::PermissionDenied => DialErrorKind::NotAllowed,
            _ => DialErrorKind::General,
        };
        Self::new(kind, format!("cannot connect to {host}:{port}: {e}"))
    }
}

/// Plain TCP, resolving `host` locally.
#[derive(Clone, Copy, Debug, Default)]
pub struct DirectDialer;

impl Dialer for DirectDialer {
    fn dial<'a>(&'a self, host: &'a str, port: u16) -> DialFuture<'a> {
        Box::pin(async move {
            let s = tokio::net::TcpStream::connect((host, port))
                .await
                .map_err(|e| DialError::from_io(host, port, &e))?;
            // Kafka is request/response; don't delay small writes.
            let _ = s.set_nodelay(true);
            Ok(Box::new(s) as BoxStream)
        })
    }

    fn describe(&self) -> String {
        "direct".into()
    }
}

/// Credentials the tunnel requires from its SOCKS5 clients.
///
/// The listener is on loopback, but other local users could reach it; random
/// per-process credentials keep them from using this kaf's cluster access.
#[derive(Clone)]
pub struct ProxyCredentials {
    pub username: String,
    pub password: String,
}

impl fmt::Debug for ProxyCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyCredentials")
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

impl ProxyCredentials {
    /// 128 random bits from the OS-seeded hasher keys of the standard library.
    pub fn random() -> Self {
        Self {
            username: "kaf".into(),
            password: format!("{:016x}{:016x}", random_u64(), random_u64()),
        }
    }
}

fn random_u64() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or_default(),
    );
    h.finish()
}

/// The last failure seen by a tunnel, for error messages: the Kafka client
/// only sees a generic SOCKS5 failure code.
#[derive(Clone, Default)]
struct LastError(Arc<Mutex<Option<String>>>);

impl LastError {
    fn set(&self, message: String) {
        tracing::debug!("tunnel: {message}");
        if let Ok(mut g) = self.0.lock() {
            *g = Some(message);
        }
    }

    fn get(&self) -> Option<String> {
        self.0.lock().ok().and_then(|g| g.clone())
    }
}

/// A running SOCKS5 listener on `127.0.0.1:<random>`.
///
/// Dropping the tunnel stops the listener and closes all tunneled connections.
pub struct Tunnel {
    addr: SocketAddr,
    credentials: ProxyCredentials,
    description: String,
    last_error: LastError,
    task: JoinHandle<()>,
}

impl fmt::Debug for Tunnel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tunnel")
            .field("addr", &self.addr)
            .field("via", &self.description)
            .finish_non_exhaustive()
    }
}

impl Tunnel {
    /// Starts the listener on the current tokio runtime.
    pub async fn start(dialer: Arc<dyn Dialer>) -> io::Result<Self> {
        Self::spawn(dialer)
    }

    pub async fn start_with(
        dialer: Arc<dyn Dialer>,
        credentials: ProxyCredentials,
    ) -> io::Result<Self> {
        Self::spawn_with(dialer, credentials)
    }

    /// [`Tunnel::start`] for synchronous callers; must run inside a tokio runtime.
    pub fn spawn(dialer: Arc<dyn Dialer>) -> io::Result<Self> {
        Self::spawn_with(dialer, ProxyCredentials::random())
    }

    pub fn spawn_with(dialer: Arc<dyn Dialer>, credentials: ProxyCredentials) -> io::Result<Self> {
        let std_listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        std_listener.set_nonblocking(true)?;
        let listener = TcpListener::from_std(std_listener)?;
        let addr = listener.local_addr()?;
        let description = dialer.describe();
        let last_error = LastError::default();
        let task = tokio::spawn(accept_loop(
            listener,
            dialer,
            credentials.clone(),
            last_error.clone(),
        ));
        tracing::debug!("tunnel ({description}) listening on {addr}");
        Ok(Self {
            addr,
            credentials,
            description,
            last_error,
            task,
        })
    }

    /// The listener address, `127.0.0.1:<port>`.
    pub fn address(&self) -> SocketAddr {
        self.addr
    }

    pub fn credentials(&self) -> &ProxyCredentials {
        &self.credentials
    }

    /// How connections are dialed, e.g. `Kubernetes port-forward (context kind, namespace kafka)`.
    pub fn description(&self) -> &str {
        &self.description
    }

    /// The most recent dial or transfer error, if any.
    pub fn last_error(&self) -> Option<String> {
        self.last_error.get()
    }
}

impl Drop for Tunnel {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn accept_loop(
    listener: TcpListener,
    dialer: Arc<dyn Dialer>,
    credentials: ProxyCredentials,
    last_error: LastError,
) {
    // Connections live in the set, so aborting this task closes them too.
    let mut conns = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let _ = stream.set_nodelay(true);
                    conns.spawn(socks::serve(
                        stream,
                        dialer.clone(),
                        credentials.clone(),
                        last_error.clone(),
                    ));
                }
                Err(e) => {
                    last_error.set(format!("tunnel listener failed: {e}"));
                    // Transient (e.g. too many open files); don't spin.
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            },
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
        }
    }
}
