//! Kubernetes support for kaf (RFC 0007).
//!
//! - [`discover`]: Kafka clusters from operator resources (Strimzi, Redpanda
//!   Operator, Confluent for Kubernetes) and plain Services with Kafka ports.
//! - [`PortForwardDialer`]: a [`kaf_tunnel::Dialer`] that maps broker hostnames
//!   (`<pod>.<service>.<ns>.svc`, `<service>.<ns>.svc`, pod IPs) to pods and
//!   opens port-forward streams through the Kubernetes API.
//! - [`secret`]: `k8s-secret:ns/name#key` references.
//! - [`access`]: SelfSubjectAccessReview checks that name missing RBAC rules.
//!
//! This is the only kaf crate that talks to Kubernetes; no kube-rs type appears
//! in its public API except [`KubeContext::client`].

pub mod access;
mod context;
pub mod discover;
mod error;
mod forward;
pub mod model;
pub mod secret;

pub use context::{KubeContext, KubeContexts, contexts};
pub use discover::{Discovery, Scope, discover};
pub use error::{Error, Result};
pub use forward::{Candidate, PortForwardDialer, Target, candidates};
pub use model::{Auth, DiscoveredCluster, KafkaUser, Listener, SecretKeyRef, Source};
