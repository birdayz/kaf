//! `kaf doctor`: step-by-step connectivity diagnosis (RFC 0002, RFC 0001).
//!
//! Runs DNS → TCP → TLS → ApiVersions → SASL → Metadata → advertised
//! listeners → full client → permission probes against the selected cluster,
//! timing each step and attaching a concrete hint to every problem. The early
//! steps use raw sockets, rustls and `kafka-protocol` codecs so each one is
//! visible on its own (RFC 0001: "Doctor implements those steps itself"); the
//! final steps go through `kaf-client` like every other command.
//!
//! Nothing here prints: front ends render the [`Report`] and may follow
//! progress through an [`Observer`].

mod flavor;
mod hints;
mod report;
mod run;
mod sasl;
mod target;
mod tls;
mod wire;

use std::time::Duration;

pub use report::{
    ApiRange, BrokerAddr, BrokerApis, CertInfo, Check, FeatureLevel, Flavor, ListenerCheck,
    MetadataInfo, RegistryInfo, Report, Settings, Status, Step, StepData, TlsInfo, TlsSettings,
};
pub use run::diagnose;

/// How doctor runs.
#[derive(Clone, Debug)]
pub struct Options {
    /// Deadline for each network operation (lookup, connect, request).
    pub timeout: Duration,
    /// Run the permission probes (describe topics, list groups).
    pub probes: bool,
    /// Check the Schema Registry when the cluster has one configured.
    pub registry: bool,
    /// Run the Kafka checks. Off (with `registry`) checks only the registry.
    pub kafka: bool,
    /// Port of the Redpanda admin API probed to identify Redpanda (default
    /// 9644). Tests point it at a closed port.
    pub admin_port: u16,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(10),
            probes: true,
            registry: true,
            kafka: true,
            admin_port: 9644,
        }
    }
}

/// Receives progress while doctor runs, e.g. to render steps live.
///
/// `Send + Sync` so that [`diagnose`] can run on a multi-threaded runtime.
pub trait Observer: Send + Sync {
    /// A step started.
    fn started(&mut self, _check: Check, _target: Option<&str>) {}
    /// A step finished.
    fn finished(&mut self, _step: &Step) {}
}

impl Observer for () {}
