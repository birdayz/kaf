//! SSH dialer: `ssh -W host:port bastion` per connection.
//!
//! Shelling out to the system `ssh` reuses the user's `~/.ssh/config`
//! (`Host` aliases, `ProxyJump`, `IdentityFile`, `ControlMaster`), keys and
//! agent for free (RFC 0007, open question 1).

use std::ffi::OsString;
use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::process::{ExitStatus, Stdio};
use std::str::FromStr;
use std::task::{Context, Poll};

use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, BufReader, ReadBuf};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::task::JoinHandle;

use crate::{BoxStream, DialError, DialFuture, Dialer};

/// `[user@]host[:port]` of an SSH bastion.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SshTarget {
    pub user: Option<String>,
    pub host: String,
    pub port: Option<u16>,
}

impl fmt::Display for SshTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(u) = &self.user {
            write!(f, "{u}@")?;
        }
        match self.port {
            Some(p) => write!(f, "{}:{p}", bracket_ipv6(&self.host)),
            None => write!(f, "{}", bracket_ipv6(&self.host)),
        }
    }
}

impl FromStr for SshTarget {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (user, rest) = match s.rsplit_once('@') {
            Some((u, r)) if !u.is_empty() => (Some(u.to_string()), r),
            Some(_) => return Err(format!("empty user in {s:?}")),
            None => (None, s),
        };
        let (host, port) = split_host_port(rest)?;
        if host.is_empty() {
            return Err(format!("missing host in {s:?}"));
        }
        // ssh would parse a leading dash as an option.
        if host.starts_with('-') || user.as_deref().is_some_and(|u| u.starts_with('-')) {
            return Err(format!("invalid ssh target {s:?}"));
        }
        Ok(Self {
            user,
            host: host.to_string(),
            port,
        })
    }
}

/// Splits `host`, `host:port`, `[v6]` or `[v6]:port`.
fn split_host_port(s: &str) -> Result<(&str, Option<u16>), String> {
    let parse_port = |p: &str| {
        p.parse::<u16>()
            .ok()
            .filter(|&p| p != 0)
            .ok_or_else(|| format!("invalid port {p:?}"))
    };
    if let Some(rest) = s.strip_prefix('[') {
        let (host, after) = rest
            .split_once(']')
            .ok_or_else(|| format!("unterminated [ in {s:?}"))?;
        return match after.strip_prefix(':') {
            Some(p) => Ok((host, Some(parse_port(p)?))),
            None if after.is_empty() => Ok((host, None)),
            None => Err(format!("unexpected {after:?} after ]")),
        };
    }
    match s.split_once(':') {
        Some((h, p)) if !p.contains(':') => Ok((h, Some(parse_port(p)?))),
        // A bare IPv6 address without brackets.
        Some(_) => Ok((s, None)),
        None => Ok((s, None)),
    }
}

fn bracket_ipv6(host: &str) -> String {
    if host.contains(':') {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

/// Dials through `ssh -W host:port` on a bastion, one ssh process per
/// connection. Add `ControlMaster auto` to your ssh config to share one SSH
/// connection between them.
#[derive(Clone, Debug)]
pub struct SshDialer {
    target: SshTarget,
    program: OsString,
}

impl SshDialer {
    /// Uses `$KAF_SSH` if set, otherwise `ssh` from `PATH`.
    pub fn new(target: SshTarget) -> Self {
        let program = std::env::var_os("KAF_SSH")
            .filter(|p| !p.is_empty())
            .unwrap_or_else(|| "ssh".into());
        Self { target, program }
    }

    pub fn with_program(target: SshTarget, program: impl Into<OsString>) -> Self {
        Self {
            target,
            program: program.into(),
        }
    }

    pub fn target(&self) -> &SshTarget {
        &self.target
    }

    /// The ssh arguments for one connection to `host:port`.
    pub fn args(&self, host: &str, port: u16) -> Vec<String> {
        let mut args = vec![
            "-W".to_string(),
            format!("{}:{port}", bracket_ipv6(host)),
            // No remote command, no tty, no agent or X11 forwarding.
            "-T".into(),
            "-a".into(),
            "-x".into(),
            "-o".into(),
            "ExitOnForwardFailure=yes".into(),
            "-o".into(),
            "ServerAliveInterval=30".into(),
        ];
        if let Some(p) = self.target.port {
            args.extend(["-p".into(), p.to_string()]);
        }
        if let Some(u) = &self.target.user {
            args.extend(["-l".into(), u.clone()]);
        }
        // Everything after -- is the destination, never an option.
        args.extend(["--".into(), self.target.host.clone()]);
        args
    }

    fn spawn(&self, host: &str, port: u16) -> io::Result<Child> {
        Command::new(&self.program)
            .args(self.args(host, port))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
    }
}

impl Dialer for SshDialer {
    fn dial<'a>(&'a self, host: &'a str, port: u16) -> DialFuture<'a> {
        Box::pin(async move {
            let mut child = self.spawn(host, port).map_err(|e| {
                let hint = if e.kind() == io::ErrorKind::NotFound {
                    " (is OpenSSH installed? set KAF_SSH to its path)"
                } else {
                    ""
                };
                DialError::general(format!(
                    "cannot run {}: {e}{hint}",
                    self.program.to_string_lossy()
                ))
            })?;
            let (Some(stdin), Some(stdout), Some(stderr)) =
                (child.stdin.take(), child.stdout.take(), child.stderr.take())
            else {
                return Err(DialError::general("ssh started without pipes"));
            };
            // Keep ssh's diagnostics for error messages instead of writing
            // them over a TUI.
            let diagnostics = tokio::spawn(async move {
                let mut collected = String::new();
                let mut lines = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    tracing::debug!("ssh: {line}");
                    if !collected.is_empty() {
                        collected.push_str("; ");
                    }
                    collected.push_str(line.trim());
                }
                collected
            });
            Ok(Box::new(SshStream {
                stdin,
                stdout,
                child: Some((child, diagnostics)),
                exit: None,
                target: format!("{host}:{port} via ssh {}", self.target),
            }) as BoxStream)
        })
    }

    fn describe(&self) -> String {
        format!("ssh via {}", self.target)
    }
}

type ExitFuture = Pin<Box<dyn Future<Output = Option<io::Error>> + Send>>;

/// The ssh child's stdout/stdin as one stream. When ssh exits with an error,
/// reads fail with its diagnostics instead of a silent EOF.
struct SshStream {
    stdin: ChildStdin,
    stdout: ChildStdout,
    /// The process (killed on drop) and its collected stderr, until EOF.
    child: Option<(Child, JoinHandle<String>)>,
    /// After EOF: waits for ssh to exit and turns a failure into an error.
    exit: Option<ExitFuture>,
    target: String,
}

async fn exit_error(
    mut child: Child,
    diagnostics: JoinHandle<String>,
    target: String,
) -> Option<io::Error> {
    let status: ExitStatus = child.wait().await.ok()?;
    if status.success() {
        return None;
    }
    let diag = diagnostics.await.unwrap_or_default();
    let detail = if diag.is_empty() {
        format!("ssh {status}")
    } else {
        diag
    };
    Some(io::Error::other(format!("{target}: {detail}")))
}

impl AsyncRead for SshStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        match Pin::new(&mut self.stdout).poll_read(cx, buf) {
            Poll::Ready(Ok(())) if buf.filled().len() == before => {
                // EOF: report why ssh ended, if it failed.
                let this = &mut *self;
                if this.exit.is_none() {
                    let Some((child, diagnostics)) = this.child.take() else {
                        return Poll::Ready(Ok(()));
                    };
                    this.exit = Some(Box::pin(exit_error(
                        child,
                        diagnostics,
                        this.target.clone(),
                    )));
                }
                match this.exit.as_mut().map(|f| f.as_mut().poll(cx)) {
                    Some(Poll::Ready(err)) => {
                        this.exit = None;
                        Poll::Ready(err.map_or(Ok(()), Err))
                    }
                    Some(Poll::Pending) => Poll::Pending,
                    None => Poll::Ready(Ok(())),
                }
            }
            other => other,
        }
    }
}

impl AsyncWrite for SshStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stdin).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stdin).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stdin).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> SshTarget {
        s.parse().unwrap()
    }

    #[test]
    fn parses_targets() {
        assert_eq!(
            t("bastion"),
            SshTarget {
                user: None,
                host: "bastion".into(),
                port: None
            }
        );
        assert_eq!(
            t("ec2-user@bastion.example.com:2222"),
            SshTarget {
                user: Some("ec2-user".into()),
                host: "bastion.example.com".into(),
                port: Some(2222)
            }
        );
        assert_eq!(t("[::1]:22").host, "::1");
        assert_eq!(t("[::1]:22").port, Some(22));
        assert_eq!(t("fe80::1").host, "fe80::1");
        assert_eq!(t("me@[::1]").to_string(), "me@[::1]");
        for bad in [
            "",
            "@host",
            "host:0",
            "host:x",
            "-oProxyCommand=evil",
            "[::1",
            "-l@h",
        ] {
            assert!(bad.parse::<SshTarget>().is_err(), "{bad:?}");
        }
    }

    #[test]
    fn builds_ssh_command() {
        let d = SshDialer::with_program(t("ec2-user@bastion:2222"), "ssh");
        assert_eq!(
            d.args("b-1.prod.kafka.eu-west-1.amazonaws.com", 9098),
            [
                "-W",
                "b-1.prod.kafka.eu-west-1.amazonaws.com:9098",
                "-T",
                "-a",
                "-x",
                "-o",
                "ExitOnForwardFailure=yes",
                "-o",
                "ServerAliveInterval=30",
                "-p",
                "2222",
                "-l",
                "ec2-user",
                "--",
                "bastion"
            ]
        );
        let d = SshDialer::with_program(t("jump"), "ssh");
        let args = d.args("fd00::5", 9092);
        assert_eq!(args[1], "[fd00::5]:9092");
        assert_eq!(&args[args.len() - 2..], ["--", "jump"]);
        assert!(!args.contains(&"-p".to_string()) && !args.contains(&"-l".to_string()));
    }
}
