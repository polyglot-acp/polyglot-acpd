//! Core protocol types, provider manifests, and session state models for `polyglot-acpd`.

pub mod acp;
pub mod error;
pub mod hub;
pub mod provider;

/// Supported ACP protocol version pinned by Polyglot.
pub const ACP_PROTOCOL_VERSION: u32 = 1;

/// Supported Polyglot Node/Hub Protocol version.
pub const HUB_PROTOCOL_VERSION: u32 = 1;

/// Default transcript delta coalescing window in milliseconds (M4-H budget).
pub const DEFAULT_DELTA_COALESCE_WINDOW_MS: u32 = 16;
