//! Core protocol types, provider manifests, ACP transport, deterministic reducer,
//! in-memory sync primitives, and stateless-disk Node/Hub Protocol v1 engine for `polyglot-acpd`.

pub mod catalog_pager;
pub mod coalescer;
pub mod config;
pub mod error;
pub mod mcp;
pub mod protocol;
pub mod providers;
pub mod runtime;
pub mod state;
pub mod sync;
pub mod transfer;

// Backward-compatible module paths preserved during the incremental ADR 0003 refactor.
pub use protocol as hub;
pub use providers::acp::{client, process, transport, wire as acp};
pub use providers::manifest as provider;
pub use runtime as engine;
pub use state as reducer;
pub use state::semantic;

/// Supported ACP protocol version pinned by Polyglot.
pub const ACP_PROTOCOL_VERSION: u32 = 1;

/// Supported Polyglot Node/Hub Protocol version.
pub const HUB_PROTOCOL_VERSION: u32 = 1;

/// Default transcript delta coalescing window in milliseconds (M4-H budget).
pub const DEFAULT_DELTA_COALESCE_WINDOW_MS: u32 = 16;

/// Returns the current UTC timestamp formatted as RFC 3339.
pub fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}
