//! Redpanda Cloud for kaf (RFC 0011): logins, the org check and Control Plane
//! discovery, mapped to [`Discovered`] clusters.
//!
//! - [`CloudTokens`] hands out a valid Cloud token: it reuses rpk's login for one
//!   organization (read-only, by org ID) or mints one with client credentials, and
//!   checks every new token against the configured org.
//! - [`ControlPlane`] lists resource groups and serverless clusters over the REST
//!   gateway and maps them with [`ControlPlane::discover`]. Only serverless
//!   clusters: their Kafka listeners take the Cloud token, dedicated and BYOC ones
//!   don't.
//!
//! Read-only against Redpanda Cloud: the API layer can only issue `GET`, on
//! `/v1/organizations/current`, `/v1/resource-groups` and
//! `/v1/serverless/clusters[/{id}]`. The one other request is the OAuth
//! token request of a client-credentials login.

mod api;
mod endpoints;
mod error;
mod jwt;
mod model;
mod rpk;
mod secret;
mod token;
mod wire;

pub use api::ControlPlane;
pub use endpoints::Endpoints;
pub use error::Error;
pub use jwt::{Claims, JwtError, REFRESH_MARGIN_SECS, Token};
pub use model::{Discovered, Discovery, HttpEndpoint, Listener, Network, State};
pub use rpk::{AuthKind, CloudAuth, RpkConfig, RpkLogin};
pub use secret::Secret;
pub use token::{Clock, CloudTokens, Login, Settings, http_client};
pub use wire::{
    NetworkingConfig, Organization, ResourceGroup, ServerlessCluster, ServerlessKafkaApi,
    ServerlessUrls,
};

pub type Result<T, E = Error> = std::result::Result<T, E>;
