//! Shared core of kaf: configuration, cluster profiles, partitioning and
//! operations. Front ends (CLI, TUI, app, MCP) call into this crate; nothing here
//! prints, prompts or exits.

pub mod browse;
pub mod config;
pub mod onboarding;
pub mod partition;
pub mod profile;
pub mod record;
pub mod record_codec;
pub mod schema_registry;
pub mod secret;
pub mod time;
pub mod topics;
pub mod via;

pub use kaf_client as client;
pub use kaf_codec as codec;
