//! Redpanda Cloud for kaf (RFC 0011): logins, the org check and Control Plane
//! discovery, mapped to [`Discovered`] clusters.
//!
//! - [`CloudTokens`] hands out a valid Cloud token: it reuses rpk's login for one
//!   organization (read-only, by org ID) or mints one with client credentials, and
//!   checks every new token against the configured org.
//! - [`ControlPlane`] lists resource groups, clusters and serverless clusters over
//!   the REST gateway and maps them with [`ControlPlane::discover`].
//! - [`DataPlane`] creates and deletes SCRAM users and ACLs on dedicated and BYOC
//!   clusters through their Data Plane API.

mod api;
mod dataplane;
mod endpoints;
mod error;
mod jwt;
mod model;
mod rpk;
mod secret;
mod token;
mod wire;

pub use api::ControlPlane;
pub use dataplane::{Acl, DataPlane, Operation, PatternType, ResourceType, ScramMechanism, User};
pub use endpoints::Endpoints;
pub use error::Error;
pub use jwt::{Claims, JwtError, REFRESH_MARGIN_SECS, Token};
pub use model::{Auth, Discovered, Discovery, HttpEndpoint, Kind, Listener, Network, State};
pub use rpk::{AuthKind, CloudAuth, RpkConfig, RpkLogin};
pub use secret::Secret;
pub use token::{Clock, CloudTokens, Login, Settings, http_client};
pub use wire::{
    Cluster, ClusterKafkaApi, Enabled, NetworkingConfig, Organization, ResourceGroup,
    SchemaRegistryStatus, ServerlessCluster, ServerlessKafkaApi, ServerlessUrls, UrlField,
};

pub type Result<T, E = Error> = std::result::Result<T, E>;
