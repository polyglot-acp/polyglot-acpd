//! Vendor-neutral ACP v1 wire schema, typed RPC client, NDJSON JSON-RPC transport, and OS
//! subprocess-tree manager (`ADR 0003 §1`).
//!
//! - **Upstream callers:** `crate::providers`, `crate::engine` (`runtime`), `crate::reducer` (`state`).
//! - **Downstream callees:** `crate::error::AcpdError`, `tokio::io`, OS process primitives.

pub mod client;
pub mod process;
pub mod transport;
pub mod wire;
