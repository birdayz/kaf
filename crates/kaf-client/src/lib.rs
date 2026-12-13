//! Facade over the Kafka client engine.
//!
//! Everything kaf needs from Kafka goes through [`Client`]. The engine (krafka,
//! RFC 0001) is an implementation detail: its types never appear in this crate's
//! public API, so it can be replaced without touching the rest of kaf.

mod acls;
mod auth;
#[cfg(feature = "aws")]
mod aws;
mod cache_support;
mod cluster;
mod error;
mod groups;
mod probes;
pub mod produce;
pub mod records;
mod spec;
pub mod time;
mod topics;
mod types;

use std::time::Duration;

use krafka::admin::AdminClient;

pub use acls::{
    AclBinding, AclCreateOutcome, AclDeleteOutcome, AclFilter, AclOperation, AclPatternType,
    AclPermissionType, AclResourceType,
};
pub use cache_support::{EpochEnd, TopicIdentity};
pub use error::{Error, Result};
pub use groups::{
    BrokerFailure, CommittedOffset, GroupDescription, GroupLag, GroupListing, GroupListings,
    GroupMember, LagBasis, OffsetPlan, OffsetTarget, PartitionLag, PartitionOutcome, PlannedOffset,
    StreamsInfo, StreamsMemberTasks, StreamsSubtopology, TopicGroupLag, TopicLag, TopicPartitions,
};
pub use spec::{
    AwsIamSpec, ConnectSpec, OidcSpec, PemIdentity, ProxySpec, SaslSpec, SecurityProtocol, TlsSpec,
};
pub use topics::{
    ConfigAlteration, ConfigChange, ConfigSource, NewTopicSpec, PartitionDetail, TopicConfig,
    TopicDetail, Watermarks, changes_visible,
};
pub use types::{BrokerInfo, ClusterInfo, TopicSummary};

pub use bytes::Bytes;
pub use produce::{
    Acks, Compression, Delivered, PendingDelivery, ProduceRecord, Producer, ProducerOptions,
    RecordPartitioner,
};
pub use records::{
    ConsumeOptions, ConsumedRecord, GroupConsumeOptions, Header, PartitionOffsets, PartitionRange,
    RecordStream, StartOffset, TimestampType,
};

/// A connection to one Kafka cluster. Cheap to share by reference.
///
/// Operations are grouped by area in submodules (`cluster`, `topics`, ...),
/// each adding an `impl Client` block.
pub struct Client {
    pub(crate) kafka: krafka::Kafka,
    pub(crate) admin: AdminClient,
    pub(crate) spec: ConnectSpec,
    /// Set when this client created or deleted topics, so the next listing
    /// fetches the cluster metadata again instead of reusing connect's.
    pub(crate) topics_changed: std::sync::atomic::AtomicBool,
}

impl Client {
    /// Connects to the cluster described by `spec`.
    pub async fn connect(spec: &ConnectSpec) -> Result<Self> {
        let auth = auth::auth_config(spec).await?;
        let mut builder = krafka::Kafka::builder(spec.bootstrap.join(","))
            .client_id(spec.client_id.clone())
            .security(auth)
            .connect_timeout(spec.timeout)
            .request_timeout(spec.timeout);
        if let Some(p) = &spec.proxy {
            builder = builder.proxy(match &p.credentials {
                Some((user, pass)) => krafka::ProxyConfig::with_credentials(&p.address, user, pass),
                None => krafka::ProxyConfig::new(&p.address),
            });
        }
        let kafka = builder.connect().await.map_err(Error::from_krafka)?;
        let admin = kafka.admin().default_api_timeout(spec.timeout);
        Ok(Self {
            kafka,
            admin,
            spec: spec.clone(),
            topics_changed: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// The parameters this client was created with.
    pub fn spec(&self) -> &ConnectSpec {
        &self.spec
    }
}

/// Default deadline for a single operation.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
