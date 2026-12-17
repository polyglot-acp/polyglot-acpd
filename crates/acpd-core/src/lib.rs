//! Core protocol types, provider manifests, ACP transport, deterministic reducer,
//! in-memory sync primitives, and stateless-disk Node/Hub Protocol v1 engine for `polyglot-acpd`.

pub mod acp;
pub mod client;
pub mod coalescer;
pub mod config;
pub mod engine;
pub mod error;
pub mod hub;
pub mod process;
pub mod provider;
pub mod reducer;
pub mod semantic;
pub mod sync;
pub mod transfer;
pub mod transport;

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
