//! The SOCKS5 tunnel end to end with real sockets and a real SOCKS5 client
//! (the one krafka uses).

use std::sync::Arc;

use kaf_tunnel::{Dialer, DirectDialer, SshDialer, Tunnel};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_socks::tcp::Socks5Stream;

/// An echo server on a random port.
async fn echo_server() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((mut s, _)) = l.accept().await {
            tokio::spawn(async move {
                let (mut r, mut w) = s.split();
                let _ = tokio::io::copy(&mut r, &mut w).await;
            });
        }
    });
    port
}

async fn connect(
    t: &Tunnel,
    target: (&str, u16),
) -> Result<Socks5Stream<tokio::net::TcpStream>, tokio_socks::Error> {
    let c = t.credentials();
    Socks5Stream::connect_with_password(t.address(), target, &c.username, &c.password).await
}

async fn roundtrip(t: &Tunnel, host: &str, port: u16) {
    let mut s = connect(t, (host, port)).await.unwrap();
    s.write_all(b"hello kafka").await.unwrap();
    let mut buf = [0u8; 11];
    s.read_exact(&mut buf).await.unwrap();
    assert_eq!(&buf, b"hello kafka");
}

#[tokio::test]
async fn direct_dialer_by_name_and_ip() {
    let port = echo_server().await;
    let t = Tunnel::start(Arc::new(DirectDialer)).await.unwrap();
    assert!(t.address().ip().is_loopback());
    roundtrip(&t, "localhost", port).await;
    roundtrip(&t, "127.0.0.1", port).await;
    // Several concurrent connections.
    let conns: Vec<_> = (0..5).map(|_| roundtrip(&t, "localhost", port)).collect();
    for c in conns {
        c.await;
    }
}

#[tokio::test]
async fn requires_the_tunnel_credentials() {
    let port = echo_server().await;
    let t = Tunnel::start(Arc::new(DirectDialer)).await.unwrap();
    let res =
        Socks5Stream::connect_with_password(t.address(), ("localhost", port), "kaf", "guess").await;
    assert!(res.is_err());
    let res = Socks5Stream::connect(t.address(), ("localhost", port)).await;
    assert!(res.is_err(), "no-auth clients are rejected");
}

#[tokio::test]
async fn dial_failures_are_reported() {
    // A port nobody listens on.
    let closed = {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        l.local_addr().unwrap().port()
    };
    let t = Tunnel::start(Arc::new(DirectDialer)).await.unwrap();
    let err = connect(&t, ("127.0.0.1", closed)).await.unwrap_err();
    assert!(
        matches!(err, tokio_socks::Error::ConnectionRefused),
        "refused maps to SOCKS5 0x05: {err:?}"
    );
    let last = t.last_error().unwrap();
    assert!(last.contains(&format!("127.0.0.1:{closed}")), "{last}");
}

#[tokio::test]
async fn dropping_the_tunnel_stops_the_listener() {
    let t = Tunnel::start(Arc::new(DirectDialer)).await.unwrap();
    let addr = t.address();
    drop(t);
    // Teardown is asynchronous: poll (bounded) until the port refuses.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if tokio::net::TcpStream::connect(addr).await.is_err() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "listener still accepting 10s after drop"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[cfg(unix)]
fn fake_ssh(dir: &std::path::Path, body: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = dir.join("fake-ssh");
    std::fs::write(&path, format!("#!/usr/bin/env bash\n{body}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

/// A stand-in for `ssh -W host:port bastion` that connects with bash's
/// /dev/tcp, so the dialer's process plumbing is tested without an sshd.
#[cfg(unix)]
#[tokio::test]
async fn ssh_dialer_splices_the_ssh_process() {
    let dir = tempfile::tempdir().unwrap();
    let ssh = fake_ssh(
        dir.path(),
        r#"while [ $# -gt 0 ]; do case "$1" in -W) hp="$2"; shift 2;; --) dest="$2"; shift 2;; *) shift;; esac; done
[ "$dest" = bastion ] || { echo "unexpected destination $dest" >&2; exit 255; }
exec 3<>"/dev/tcp/${hp%:*}/${hp##*:}" || exit 255
cat <&3 & cat >&3"#,
    );
    let port = echo_server().await;
    let dialer = SshDialer::with_program("me@bastion".parse().unwrap(), ssh);
    assert_eq!(dialer.describe(), "ssh via me@bastion");
    let t = Tunnel::start(Arc::new(dialer)).await.unwrap();
    roundtrip(&t, "127.0.0.1", port).await;
}

#[cfg(unix)]
#[tokio::test]
async fn ssh_failures_carry_ssh_diagnostics() {
    let dir = tempfile::tempdir().unwrap();
    let ssh = fake_ssh(
        dir.path(),
        "echo 'ssh: Could not resolve hostname bastion: Name or service not known' >&2; exit 255",
    );
    let dialer = SshDialer::with_program("bastion".parse().unwrap(), ssh);
    let mut stream = dialer.dial("broker", 9092).await.unwrap();
    let mut buf = Vec::new();
    let err = stream.read_to_end(&mut buf).await.unwrap_err();
    let msg = err.to_string();
    assert!(msg.contains("broker:9092 via ssh bastion"), "{msg}");
    assert!(msg.contains("Could not resolve hostname"), "{msg}");

    let missing = SshDialer::with_program("bastion".parse().unwrap(), dir.path().join("nope"));
    let err = missing.dial("broker", 9092).await.err().unwrap();
    assert!(err.message.contains("cannot run"), "{}", err.message);
}
