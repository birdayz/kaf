//! Server side of SOCKS5 (RFC 1928) with username/password auth (RFC 1929),
//! CONNECT only.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::{DialErrorKind, Dialer, LastError, ProxyCredentials};

const VERSION: u8 = 0x05;
const AUTH_VERSION: u8 = 0x01;
const METHOD_USER_PASS: u8 = 0x02;
const METHOD_NONE_ACCEPTABLE: u8 = 0xff;
const CMD_CONNECT: u8 = 0x01;
const ATYP_IPV4: u8 = 0x01;
const ATYP_DOMAIN: u8 = 0x03;
const ATYP_IPV6: u8 = 0x04;

/// SOCKS5 reply codes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Reply {
    Succeeded = 0x00,
    GeneralFailure = 0x01,
    NotAllowed = 0x02,
    HostUnreachable = 0x04,
    ConnectionRefused = 0x05,
    CommandNotSupported = 0x07,
    AddressTypeNotSupported = 0x08,
}

impl From<DialErrorKind> for Reply {
    fn from(k: DialErrorKind) -> Self {
        match k {
            DialErrorKind::HostUnreachable => Reply::HostUnreachable,
            DialErrorKind::ConnectionRefused => Reply::ConnectionRefused,
            DialErrorKind::NotAllowed => Reply::NotAllowed,
            DialErrorKind::General => Reply::GeneralFailure,
        }
    }
}

/// The client's handshake must complete within this time; dialing is not
/// included (the Kafka client applies its own connect timeout).
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Request {
    Connect { host: String, port: u16 },
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum HandshakeError {
    #[error("i/o: {0}")]
    Io(#[from] std::io::Error),
    #[error("not a SOCKS5 client (version {0})")]
    Version(u8),
    #[error("client offers no username/password authentication")]
    NoAcceptableMethod,
    #[error("invalid proxy credentials")]
    BadCredentials,
    #[error("unsupported SOCKS5 command {0}")]
    Command(u8),
    #[error("unsupported address type {0}")]
    AddressType(u8),
    #[error("domain name is not UTF-8")]
    Domain,
    #[error("handshake timed out")]
    Timeout,
}

pub(crate) async fn serve(
    mut client: TcpStream,
    dialer: Arc<dyn Dialer>,
    credentials: ProxyCredentials,
    last_error: LastError,
) {
    let request =
        match tokio::time::timeout(HANDSHAKE_TIMEOUT, handshake(&mut client, &credentials)).await {
            Ok(Ok(r)) => r,
            Ok(Err(e)) => {
                let reply = match e {
                    HandshakeError::Command(_) => Some(Reply::CommandNotSupported),
                    HandshakeError::AddressType(_) => Some(Reply::AddressTypeNotSupported),
                    _ => None,
                };
                if let Some(r) = reply {
                    let _ = send_reply(&mut client, r).await;
                }
                tracing::debug!("tunnel: rejected SOCKS5 client: {e}");
                return;
            }
            Err(_) => {
                tracing::debug!("tunnel: {}", HandshakeError::Timeout);
                return;
            }
        };
    let Request::Connect { host, port } = request;
    tracing::debug!("tunnel: CONNECT {host}:{port} via {}", dialer.describe());
    let mut upstream = match dialer.dial(&host, port).await {
        Ok(s) => s,
        Err(e) => {
            last_error.set(e.message.clone());
            let _ = send_reply(&mut client, e.kind.into()).await;
            return;
        }
    };
    if send_reply(&mut client, Reply::Succeeded).await.is_err() {
        return;
    }
    if let Err(e) = tokio::io::copy_bidirectional(&mut client, &mut upstream).await {
        // Resets by the client when kaf closes are normal; anything coming
        // from the upstream (e.g. ssh or port-forward errors) is worth keeping.
        if !matches!(
            e.kind(),
            std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
        ) {
            last_error.set(format!("connection to {host}:{port}: {e}"));
        }
    }
}

/// Runs the SOCKS5 handshake up to (and excluding) the reply to the request.
pub(crate) async fn handshake<S: AsyncRead + AsyncWrite + Unpin>(
    s: &mut S,
    credentials: &ProxyCredentials,
) -> Result<Request, HandshakeError> {
    // Greeting: VER NMETHODS METHODS...
    let [ver, n] = read_array(s).await?;
    if ver != VERSION {
        return Err(HandshakeError::Version(ver));
    }
    let mut methods = vec![0u8; n as usize];
    s.read_exact(&mut methods).await?;
    if !methods.contains(&METHOD_USER_PASS) {
        s.write_all(&[VERSION, METHOD_NONE_ACCEPTABLE]).await?;
        return Err(HandshakeError::NoAcceptableMethod);
    }
    s.write_all(&[VERSION, METHOD_USER_PASS]).await?;

    // RFC 1929: VER ULEN UNAME PLEN PASSWD
    let [ver, ulen] = read_array(s).await?;
    if ver != AUTH_VERSION {
        return Err(HandshakeError::Version(ver));
    }
    let mut user = vec![0u8; ulen as usize];
    s.read_exact(&mut user).await?;
    let [plen] = read_array(s).await?;
    let mut pass = vec![0u8; plen as usize];
    s.read_exact(&mut pass).await?;
    let ok = constant_time_eq(&user, credentials.username.as_bytes())
        & constant_time_eq(&pass, credentials.password.as_bytes());
    s.write_all(&[AUTH_VERSION, if ok { 0x00 } else { 0x01 }])
        .await?;
    if !ok {
        return Err(HandshakeError::BadCredentials);
    }

    // Request: VER CMD RSV ATYP DST.ADDR DST.PORT
    let [ver, cmd, _rsv, atyp] = read_array(s).await?;
    if ver != VERSION {
        return Err(HandshakeError::Version(ver));
    }
    let host = match atyp {
        ATYP_IPV4 => Ipv4Addr::from(read_array::<4, _>(s).await?).to_string(),
        ATYP_IPV6 => Ipv6Addr::from(read_array::<16, _>(s).await?).to_string(),
        ATYP_DOMAIN => {
            let [len] = read_array(s).await?;
            let mut name = vec![0u8; len as usize];
            s.read_exact(&mut name).await?;
            String::from_utf8(name).map_err(|_| HandshakeError::Domain)?
        }
        other => {
            // Consume nothing more; the connection is closed after the reply.
            return Err(HandshakeError::AddressType(other));
        }
    };
    let port = u16::from_be_bytes(read_array(s).await?);
    if cmd != CMD_CONNECT {
        return Err(HandshakeError::Command(cmd));
    }
    Ok(Request::Connect { host, port })
}

async fn send_reply<S: AsyncWrite + Unpin>(s: &mut S, reply: Reply) -> std::io::Result<()> {
    // BND.ADDR/BND.PORT are not meaningful for an in-process proxy.
    s.write_all(&[VERSION, reply as u8, 0x00, ATYP_IPV4, 0, 0, 0, 0, 0, 0])
        .await?;
    s.flush().await
}

async fn read_array<const N: usize, S: AsyncRead + Unpin>(s: &mut S) -> std::io::Result<[u8; N]> {
    let mut buf = [0u8; N];
    s.read_exact(&mut buf).await?;
    Ok(buf)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    fn creds() -> ProxyCredentials {
        ProxyCredentials {
            username: "kaf".into(),
            password: "pw".into(),
        }
    }

    async fn run(input: Vec<u8>) -> (Result<Request, HandshakeError>, Vec<u8>) {
        let (mut client, mut server) = duplex(1024);
        client.write_all(&input).await.unwrap();
        let res = handshake(&mut server, &creds()).await;
        drop(server);
        let mut out = Vec::new();
        client.read_to_end(&mut out).await.unwrap();
        (res, out)
    }

    fn auth(user: &[u8], pass: &[u8]) -> Vec<u8> {
        let mut v = vec![VERSION, 1, METHOD_USER_PASS, AUTH_VERSION, user.len() as u8];
        v.extend_from_slice(user);
        v.push(pass.len() as u8);
        v.extend_from_slice(pass);
        v
    }

    #[tokio::test]
    async fn connect_with_domain_name() {
        let mut input = auth(b"kaf", b"pw");
        let host = b"kafka-0.kafka.ns.svc.cluster.local";
        input.extend_from_slice(&[VERSION, CMD_CONNECT, 0, ATYP_DOMAIN, host.len() as u8]);
        input.extend_from_slice(host);
        input.extend_from_slice(&9092u16.to_be_bytes());
        let (res, out) = run(input).await;
        assert_eq!(
            res.unwrap(),
            Request::Connect {
                host: "kafka-0.kafka.ns.svc.cluster.local".into(),
                port: 9092
            }
        );
        assert_eq!(out, [VERSION, METHOD_USER_PASS, AUTH_VERSION, 0]);
    }

    #[tokio::test]
    async fn connect_with_ip_addresses() {
        let mut input = auth(b"kaf", b"pw");
        input.extend_from_slice(&[VERSION, CMD_CONNECT, 0, ATYP_IPV4, 10, 0, 0, 7, 0x23, 0x84]);
        let (res, _) = run(input).await;
        assert_eq!(
            res.unwrap(),
            Request::Connect {
                host: "10.0.0.7".into(),
                port: 9092
            }
        );

        let mut input = auth(b"kaf", b"pw");
        input.extend_from_slice(&[VERSION, CMD_CONNECT, 0, ATYP_IPV6]);
        input.extend_from_slice(&Ipv6Addr::LOCALHOST.octets());
        input.extend_from_slice(&80u16.to_be_bytes());
        let (res, _) = run(input).await;
        assert_eq!(
            res.unwrap(),
            Request::Connect {
                host: "::1".into(),
                port: 80
            }
        );
    }

    #[tokio::test]
    async fn rejects_wrong_credentials() {
        let (res, out) = run(auth(b"kaf", b"nope")).await;
        assert!(matches!(res, Err(HandshakeError::BadCredentials)));
        assert_eq!(out, [VERSION, METHOD_USER_PASS, AUTH_VERSION, 1]);
    }

    #[tokio::test]
    async fn rejects_clients_without_password_auth() {
        let (res, out) = run(vec![VERSION, 1, 0x00]).await;
        assert!(matches!(res, Err(HandshakeError::NoAcceptableMethod)));
        assert_eq!(out, [VERSION, METHOD_NONE_ACCEPTABLE]);
    }

    #[tokio::test]
    async fn rejects_other_commands_and_versions() {
        let mut input = auth(b"kaf", b"pw");
        input.extend_from_slice(&[VERSION, 0x02, 0, ATYP_IPV4, 1, 2, 3, 4, 0, 80]);
        let (res, _) = run(input).await;
        assert!(matches!(res, Err(HandshakeError::Command(2))));

        let (res, _) = run(vec![0x04, 1, 0]).await;
        assert!(matches!(res, Err(HandshakeError::Version(4))));
    }

    #[test]
    fn constant_time_compare() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
    }
}
