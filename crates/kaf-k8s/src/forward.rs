//! The Kubernetes port-forward dialer: maps a broker address to a pod and
//! opens a port-forward stream to it through the API server (RFC 0007).

use std::fmt;
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use k8s_openapi::api::core::v1::{Pod, Service};
use k8s_openapi::api::discovery::v1::EndpointSlice;
use kaf_tunnel::{
    BoxStream, DialError, DialErrorKind, DialFuture, Dialer, ReadyFuture, RouteFuture,
};
use kube::Api;
use kube::api::{ListParams, Portforwarder};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::sync::OnceCell;

use crate::KubeContext;
use crate::error::{ApiMessage, status_code};

/// One interpretation of a broker hostname.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Candidate {
    /// `<pod>.<service>.<ns>.svc[...]`: per-pod DNS of a headless Service.
    PodOfService {
        pod: String,
        service: String,
        namespace: String,
    },
    /// `<service>.<ns>.svc[...]`: a Service (bootstrap / ClusterIP).
    Service { service: String, namespace: String },
    /// A bare pod name.
    Pod { pod: String, namespace: String },
    /// Brokers advertising pod IPs.
    PodIp(IpAddr),
}

impl fmt::Display for Candidate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PodOfService {
                pod,
                service,
                namespace,
            } => write!(f, "pod {pod} of service {namespace}/{service}"),
            Self::Service { service, namespace } => write!(f, "service {namespace}/{service}"),
            Self::Pod { pod, namespace } => write!(f, "pod {namespace}/{pod}"),
            Self::PodIp(ip) => write!(f, "pod with IP {ip}"),
        }
    }
}

/// The interpretations of `host` to try, in order. Names without `.svc`
/// are resolved relative to `default_ns` like in-cluster DNS search paths.
pub fn candidates(host: &str, default_ns: &str) -> Result<Vec<Candidate>, String> {
    if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
        return Ok(vec![Candidate::PodIp(ip)]);
    }
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    let labels: Vec<&str> = host.split('.').collect();
    if labels.iter().any(|l| l.is_empty()) {
        return Err(format!("{host:?} is not a valid hostname"));
    }
    let pos = |pod: &str, svc: &str, ns: &str| Candidate::PodOfService {
        pod: pod.into(),
        service: svc.into(),
        namespace: ns.into(),
    };
    let svc = |svc: &str, ns: &str| Candidate::Service {
        service: svc.into(),
        namespace: ns.into(),
    };
    let not_cluster = || {
        format!(
            "{host} is not an in-cluster address (expected <pod>.<service>.<namespace>.svc or <service>.<namespace>.svc); use the cluster's internal listener, or connect without the k8s tunnel"
        )
    };
    // Anything after "svc" is the cluster domain (cluster.local or custom).
    match labels.iter().position(|l| *l == "svc") {
        Some(3) => Ok(vec![pos(labels[0], labels[1], labels[2])]),
        Some(2) => Ok(vec![svc(labels[0], labels[1])]),
        Some(_) => Err(not_cluster()),
        None => match labels.as_slice() {
            [one] => Ok(vec![
                svc(one, default_ns),
                Candidate::Pod {
                    pod: one.to_string(),
                    namespace: default_ns.into(),
                },
            ]),
            [a, b] => Ok(vec![svc(a, b), pos(a, b, default_ns)]),
            [a, b, c] => Ok(vec![pos(a, b, c)]),
            _ => Err(not_cluster()),
        },
    }
}

/// A pod port to forward to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub namespace: String,
    pub pod: String,
    pub port: u16,
}

/// Dials `host:port` through a Kubernetes port-forward.
///
/// Each connection resolves the pod again and opens its own port-forward
/// stream, so restarted or rescheduled pods are picked up by the next
/// connection the Kafka client makes.
#[derive(Clone, Debug)]
pub struct PortForwardDialer {
    /// Connected on first use for dialers made with [`PortForwardDialer::lazy`].
    ctx: Arc<OnceCell<KubeContext>>,
    context: Option<String>,
    namespace: Option<String>,
}

impl PortForwardDialer {
    pub fn new(ctx: KubeContext) -> Self {
        Self {
            context: ctx.context().map(str::to_string),
            namespace: Some(ctx.namespace().to_string()),
            ctx: Arc::new(OnceCell::new_with(Some(ctx))),
        }
    }

    /// A dialer that loads the kubeconfig on the first connection (or
    /// [`PortForwardDialer::ready`]), so it can be created without I/O.
    /// `None` = the current context / the context's namespace.
    pub fn lazy(context: Option<String>, namespace: Option<String>) -> Self {
        Self {
            ctx: Arc::new(OnceCell::new()),
            context,
            namespace,
        }
    }

    /// Connects to the Kubernetes API (once); errors say what to fix.
    pub async fn ready(&self) -> crate::Result<&KubeContext> {
        self.ctx
            .get_or_try_init(|| {
                KubeContext::connect(self.context.as_deref(), self.namespace.as_deref())
            })
            .await
    }

    /// Maps `host:port` to a pod and container port.
    pub async fn resolve(&self, host: &str, port: u16) -> Result<Target, DialError> {
        let ctx = self
            .ready()
            .await
            .map_err(|e| DialError::general(e.to_string()))?;
        let cands = candidates(host, ctx.namespace()).map_err(DialError::unreachable)?;
        let mut tried = Vec::new();
        for c in &cands {
            match self.resolve_candidate(ctx, c, port).await {
                Ok(t) => return Ok(t),
                Err(Miss::Forbidden(m)) => {
                    return Err(DialError::new(
                        DialErrorKind::NotAllowed,
                        format!("{host}:{port}: {m}"),
                    ));
                }
                Err(Miss::Api(m)) => return Err(DialError::general(format!("{host}:{port}: {m}"))),
                Err(Miss::NotHere(m)) => tried.push(m),
            }
        }
        let hint = if host.contains(".svc") || host.parse::<IpAddr>().is_ok() {
            ""
        } else {
            " (not an in-cluster address, so the k8s tunnel can't reach it: use the in-cluster Service address, e.g. the cluster's internal listener or registry Service, or --via direct)"
        };
        Err(DialError::unreachable(format!(
            "cannot map {host}:{port} to a pod ({}): {}{hint}",
            ctx.describe(),
            tried.join("; ")
        )))
    }

    async fn resolve_candidate(
        &self,
        ctx: &KubeContext,
        c: &Candidate,
        port: u16,
    ) -> Result<Target, Miss> {
        let client = ctx.client().clone();
        match c {
            Candidate::PodOfService {
                pod,
                service,
                namespace,
            } => {
                let slices = self.slices(ctx, namespace, service).await?;
                let by_hostname = slices
                    .iter()
                    .flat_map(|s| &s.endpoints)
                    .find(|e| e.hostname.as_deref() == Some(pod.as_str()))
                    .and_then(|e| e.target_ref.as_ref())
                    .filter(|r| r.kind.as_deref() == Some("Pod"))
                    .and_then(|r| r.name.clone());
                if let Some(name) = by_hostname {
                    return Ok(Target {
                        namespace: namespace.clone(),
                        pod: name,
                        port,
                    });
                }
                // Not (yet) in the EndpointSlices, e.g. a not-ready broker
                // without publishNotReadyAddresses: check hostname/subdomain.
                let api: Api<Pod> = Api::namespaced(client, namespace);
                let p = api
                    .get_opt(pod)
                    .await
                    .map_err(|e| Miss::from_kube(&e, "get pods"))?;
                match p.and_then(|p| p.spec) {
                    Some(spec) if spec.subdomain.as_deref() == Some(service.as_str()) => {
                        Ok(Target {
                            namespace: namespace.clone(),
                            pod: pod.clone(),
                            port,
                        })
                    }
                    _ => Err(Miss::NotHere(format!(
                        "no pod with hostname {pod} behind service {namespace}/{service}"
                    ))),
                }
            }
            Candidate::Service { service, namespace } => {
                let api: Api<Service> = Api::namespaced(client, namespace);
                let svc = api
                    .get_opt(service)
                    .await
                    .map_err(|e| Miss::from_kube(&e, "get services"))?
                    .ok_or_else(|| Miss::NotHere(format!("{c} not found")))?;
                let spec = svc.spec.unwrap_or_default();
                let headless = spec.cluster_ip.as_deref() == Some("None");
                let ports = spec.ports.unwrap_or_default();
                let svc_port = ports.iter().find(|p| p.port == i32::from(port));
                if svc_port.is_none() && !headless {
                    let list: Vec<String> = ports.iter().map(|p| p.port.to_string()).collect();
                    return Err(Miss::NotHere(format!(
                        "{c} has no port {port} (ports: {})",
                        list.join(", ")
                    )));
                }
                let slices = self.slices(ctx, namespace, service).await?;
                for s in &slices {
                    // The EndpointSlice port carries the resolved target port
                    // (also for named targetPorts).
                    let target_port = match svc_port {
                        Some(sp) => s
                            .ports
                            .iter()
                            .flatten()
                            .find(|p| {
                                p.name == sp.name
                                    || (sp.name.is_none() && p.name.as_deref() == Some(""))
                            })
                            .and_then(|p| p.port)
                            .and_then(|p| u16::try_from(p).ok()),
                        None => Some(port),
                    };
                    let Some(target_port) = target_port else {
                        continue;
                    };
                    let ready = s.endpoints.iter().find(|e| {
                        e.conditions.as_ref().and_then(|c| c.ready).unwrap_or(true)
                            && e.target_ref.as_ref().and_then(|r| r.kind.as_deref()) == Some("Pod")
                    });
                    if let Some(name) = ready
                        .and_then(|e| e.target_ref.as_ref())
                        .and_then(|r| r.name.clone())
                    {
                        return Ok(Target {
                            namespace: namespace.clone(),
                            pod: name,
                            port: target_port,
                        });
                    }
                }
                Err(Miss::NotHere(format!("{c} has no ready pods")))
            }
            Candidate::Pod { pod, namespace } => {
                let api: Api<Pod> = Api::namespaced(client, namespace);
                match api
                    .get_opt(pod)
                    .await
                    .map_err(|e| Miss::from_kube(&e, "get pods"))?
                {
                    Some(_) => Ok(Target {
                        namespace: namespace.clone(),
                        pod: pod.clone(),
                        port,
                    }),
                    None => Err(Miss::NotHere(format!("{c} not found"))),
                }
            }
            Candidate::PodIp(ip) => {
                let lp = ListParams::default().fields(&format!("status.podIP={ip}"));
                let all: Api<Pod> = Api::all(client.clone());
                let pods = match all.list(&lp).await {
                    Ok(l) => l.items,
                    // Namespace-scoped users: look in the default namespace.
                    Err(e) if status_code(&e) == Some(403) => {
                        let api: Api<Pod> = Api::namespaced(client, ctx.namespace());
                        api.list(&lp)
                            .await
                            .map_err(|e| Miss::from_kube(&e, "list pods"))?
                            .items
                    }
                    Err(e) => return Err(Miss::from_kube(&e, "list pods")),
                };
                pods.into_iter()
                    .filter(|p| {
                        p.status.as_ref().and_then(|s| s.phase.as_deref()) == Some("Running")
                    })
                    .find_map(|p| {
                        Some(Target {
                            namespace: p.metadata.namespace?,
                            pod: p.metadata.name?,
                            port,
                        })
                    })
                    .ok_or_else(|| Miss::NotHere(format!("no running {c}")))
            }
        }
    }

    async fn slices(
        &self,
        ctx: &KubeContext,
        namespace: &str,
        service: &str,
    ) -> Result<Vec<EndpointSlice>, Miss> {
        let api: Api<EndpointSlice> = Api::namespaced(ctx.client().clone(), namespace);
        let lp = ListParams::default().labels(&format!("kubernetes.io/service-name={service}"));
        Ok(api
            .list(&lp)
            .await
            .map_err(|e| Miss::from_kube(&e, "list endpointslices"))?
            .items)
    }

    async fn forward(&self, ctx: &KubeContext, t: &Target) -> Result<BoxStream, DialError> {
        let api: Api<Pod> = Api::namespaced(ctx.client().clone(), &t.namespace);
        let what = format!("port-forward to pod {}/{}:{}", t.namespace, t.pod, t.port);
        let mut pf = api.portforward(&t.pod, &[t.port]).await.map_err(|e| {
            let kind = match status_code(&e) {
                Some(403) => DialErrorKind::NotAllowed,
                Some(404) => DialErrorKind::HostUnreachable,
                _ => DialErrorKind::General,
            };
            DialError::new(kind, format!("{what} failed: {}", ApiMessage(&e)))
        })?;
        let (Some(stream), Some(error)) = (pf.take_stream(t.port), pf.take_error(t.port)) else {
            return Err(DialError::general(format!("{what}: no stream")));
        };
        Ok(Box::new(ForwardStream {
            stream,
            error: Some(Box::pin(error)),
            pf,
            what,
        }))
    }
}

/// Why a candidate didn't resolve.
enum Miss {
    /// Doesn't exist; try the next interpretation.
    NotHere(String),
    Forbidden(String),
    Api(String),
}

impl Miss {
    fn from_kube(e: &kube::Error, action: &str) -> Self {
        match status_code(e) {
            Some(403) => Self::Forbidden(format!("cannot {action}: {}", ApiMessage(e))),
            Some(404) => Self::NotHere(e.to_string()),
            _ => Self::Api(format!("cannot {action}: {}", ApiMessage(e))),
        }
    }
}

impl Dialer for PortForwardDialer {
    fn dial<'a>(&'a self, host: &'a str, port: u16) -> DialFuture<'a> {
        Box::pin(async move {
            let target = self.resolve(host, port).await?;
            tracing::debug!(
                "k8s: {host}:{port} -> pod {}/{}:{}",
                target.namespace,
                target.pod,
                target.port
            );
            let ctx = self
                .ready()
                .await
                .map_err(|e| DialError::general(e.to_string()))?;
            self.forward(ctx, &target).await
        })
    }

    fn describe(&self) -> String {
        let place = match self.ctx.get() {
            Some(ctx) => ctx.describe(),
            None => format!(
                "context {}, namespace {}",
                self.context.as_deref().unwrap_or("current"),
                self.namespace.as_deref().unwrap_or("default")
            ),
        };
        format!("Kubernetes port-forward ({place})")
    }

    fn ready(&self) -> ReadyFuture<'_> {
        Box::pin(async move {
            PortForwardDialer::ready(self)
                .await
                .map(drop)
                .map_err(|e| DialError::general(e.to_string()))
        })
    }

    fn route<'a>(&'a self, host: &'a str, port: u16) -> RouteFuture<'a> {
        Box::pin(async move {
            let t = self.resolve(host, port).await?;
            Ok(format!("pod {}/{}:{}", t.namespace, t.pod, t.port))
        })
    }
}

type ErrorFuture = Pin<Box<dyn Future<Output = Option<String>> + Send>>;

/// A port-forward stream. Errors the API server reports on the port's error
/// channel (e.g. nothing listening in the pod) surface as read errors
/// instead of a silent EOF.
struct ForwardStream {
    stream: DuplexStream,
    error: Option<ErrorFuture>,
    pf: Portforwarder,
    what: String,
}

impl Drop for ForwardStream {
    fn drop(&mut self) {
        self.pf.abort();
    }
}

impl AsyncRead for ForwardStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        match Pin::new(&mut self.stream).poll_read(cx, buf) {
            Poll::Ready(Ok(())) if buf.filled().len() == before => {
                let this = &mut *self;
                match this.error.as_mut().map(|f| f.as_mut().poll(cx)) {
                    Some(Poll::Ready(err)) => {
                        this.error = None;
                        match err {
                            Some(msg) => {
                                Poll::Ready(Err(io::Error::other(format!("{}: {msg}", this.what))))
                            }
                            None => Poll::Ready(Ok(())),
                        }
                    }
                    Some(Poll::Pending) => Poll::Pending,
                    None => Poll::Ready(Ok(())),
                }
            }
            other => other,
        }
    }
}

impl AsyncWrite for ForwardStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pos(pod: &str, svc: &str, ns: &str) -> Candidate {
        Candidate::PodOfService {
            pod: pod.into(),
            service: svc.into(),
            namespace: ns.into(),
        }
    }

    fn svc(s: &str, ns: &str) -> Candidate {
        Candidate::Service {
            service: s.into(),
            namespace: ns.into(),
        }
    }

    #[test]
    fn maps_broker_hostnames() {
        let c = |h: &str| candidates(h, "default").unwrap();
        // Strimzi (incl. node pools), Redpanda, plain StatefulSets.
        assert_eq!(
            c("my-cluster-kafka-0.my-cluster-kafka-brokers.kafka.svc"),
            [pos(
                "my-cluster-kafka-0",
                "my-cluster-kafka-brokers",
                "kafka"
            )]
        );
        assert_eq!(
            c("my-cluster-pool-a-3.my-cluster-kafka-brokers.kafka.svc.cluster.local"),
            [pos(
                "my-cluster-pool-a-3",
                "my-cluster-kafka-brokers",
                "kafka"
            )]
        );
        assert_eq!(
            c("redpanda-1.redpanda.redpanda.svc.cluster.local."),
            [pos("redpanda-1", "redpanda", "redpanda")]
        );
        assert_eq!(
            c("kafka-0.kafka.data.svc.k8s.corp"),
            [pos("kafka-0", "kafka", "data")]
        );
        // Bootstrap services.
        assert_eq!(
            c("my-cluster-kafka-bootstrap.kafka.svc"),
            [svc("my-cluster-kafka-bootstrap", "kafka")]
        );
        assert_eq!(c("Kafka.Data.SVC.cluster.local"), [svc("kafka", "data")]);
        // Search-path style short names.
        assert_eq!(
            c("kafka"),
            [
                svc("kafka", "default"),
                Candidate::Pod {
                    pod: "kafka".into(),
                    namespace: "default".into()
                }
            ]
        );
        assert_eq!(
            c("kafka.data"),
            [svc("kafka", "data"), pos("kafka", "data", "default")]
        );
        assert_eq!(c("kafka-0.kafka.data"), [pos("kafka-0", "kafka", "data")]);
        // Pod IPs.
        assert_eq!(
            c("10.42.0.7"),
            [Candidate::PodIp("10.42.0.7".parse().unwrap())]
        );
        assert_eq!(c("fd00::7"), [Candidate::PodIp("fd00::7".parse().unwrap())]);
    }

    #[test]
    fn rejects_non_cluster_addresses() {
        for h in [
            "b-1.prod.kafka.eu-west-1.amazonaws.com",
            "a.b.c.d.svc",
            "svc.cluster.local",
            "a..b",
        ] {
            let err = candidates(h, "default").unwrap_err();
            assert!(err.contains(h) || err.contains("valid"), "{h}: {err}");
        }
    }
}
