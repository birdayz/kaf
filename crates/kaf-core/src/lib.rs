//! Shared core of kaf: configuration, cluster profiles, partitioning and
//! operations. Front ends (CLI, TUI, app, MCP) call into this crate; nothing here
//! prints, prompts or exits.

pub mod browse;
pub mod cache;
pub mod config;
pub mod k8s;
pub mod manage;
pub mod onboarding;
pub mod partition;
pub mod plans;
pub mod profile;
pub mod provider;
pub mod record;
pub mod record_codec;
pub mod schema_admin;
pub mod schema_file;
pub mod schema_registry;
pub mod schema_transfer;
pub mod secret;
pub mod sr_probe;
pub mod topics;
pub mod units;
pub mod via;

pub use kaf_client as client;
/// One parser/formatter for times, shared with kaf-client's offset targets.
pub use kaf_client::time;
pub use kaf_codec as codec;
