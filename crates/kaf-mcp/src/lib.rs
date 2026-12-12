//! kaf's MCP server (RFC 0004): exposes kaf's operations to AI agents over
//! stdio, using the official Rust SDK (`rmcp`).
//!
//! - Access tiers ([`Tier`]): tools above the effective tier are not listed.
//! - Cluster scope ([`Selection`]): one cluster by default, more on request;
//!   tools then take a `cluster` argument restricted to that set.
//! - Every tool returns `structuredContent` matching its output schema plus a
//!   short text summary; failures are `isError` results with hints.
//!
//! Nothing here prints: `kaf-cli` wires [`KafServer`] to stdio.

mod access;
mod audit;
mod error;
pub mod install;
mod prompts;
mod resources;
mod scope;
mod server;
mod tools;
mod util;

pub use access::{AccessError, Tier};
pub use error::{ErrorKind, ToolError};
pub use scope::{Scope, ScopeError, Selection};
pub use server::{KafServer, Options, ServeError, serve_stdio};
pub use tools::{ToolInfo, tool_infos};
