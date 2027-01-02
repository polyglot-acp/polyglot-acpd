//! Centralized operational configuration and injectable host policy (`ADR 0003` / `AGENTS.md §3`).
//!
//! - **Upstream callers:** `acpd-ffi`, `acpd-daemon`, SDK hosts, and `acpd-core::engine` (`runtime`).
//! - **Downstream callees:** `crate::hub::BranchReturnPolicy` and `std` only.

mod host_policy;
mod runtime;

pub use host_policy::HostPolicy;
pub use runtime::{
    BranchLimits, ExternalMcpBridgeConfig, IdleReaperConfig, McpProtocolConfig, RuntimeConfig,
    RuntimeLimits, TelemetryConfig, TimeoutBudget,
};
