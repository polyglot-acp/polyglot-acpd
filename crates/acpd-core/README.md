# `acpd-core` — Stateless-Disk Multi-Agent ACP Core Runtime

Shared Rust core powering both `acpd-ffi` (Desktop embedded C-ABI) and `acpd-daemon` (headless Cloud Worker `--connect-ws` / UDS sidecar) with zero disk database dependency (see [ADR 0003](../../docs/adr/0003-layered-runtime-architecture-and-turn-snapshots.md) and [AGENTS.md](../../AGENTS.md)).

## Top-Level Architecture (`src/`)

- [`protocol/`](./src/protocol/README.md) — Hub Protocol v1 wire envelopes, typed commands, transcript & branch schemas.
- [`mcp/`](./src/mcp/README.md) — Single Source of Truth for the standard `polyglot_app` MCP protocol specification, `initialize.instructions`, core tool schemas, argument validation, pluggable `HostExtensionBridge`, and transport-agnostic JSON-RPC 2.0 router ([ADR 0005](../../docs/adr/0005-unified-polyglot-mcp-protocol.md)).
- [`config/`](./src/config/README.md) — Centralized `RuntimeConfig` timeout/limit budgets and injectable `HostPolicy` (SDK-ready decoupling).
- [`providers/`](./src/providers/README.md) — Declarative YAML manifests, generic ACP transport/process-tree primitives, and per-vendor quirk adapters (`agy`, `codex`, `grok`, `deepseek`).
- [`state/`](./src/state/README.md) — Pure, zero-IO in-memory `SessionState`, ACP reducer, L1->L2 semantic aggregator, mainline reset/undo, and side-branch lifecycle/landing state machines.
- [`runtime/`](./src/runtime/README.md) — Async `AcpdEngine` orchestrator owning subprocess pools, prompt/steer/queue execution, approval arbitration, and side-branch orchestration (`runtime/branch/`).
- [`catalog_pager/`](./src/catalog_pager/README.md) — Pure 256 KiB outer-envelope catalog/detail projector, restart-safe tag tracker, streaming asset resolver, and 4 orthogonal wire paginators (`ADR 0007`).
- Supporting infrastructure: `coalescer.rs` (16 ms leading-edge delta batching), `sync.rs` (ring-buffer replay & idempotency window), `transfer.rs` (chunked SHA-256 file staging), `error.rs` (`AcpdError`).

## Upstream / Downstream Map

- **Upstream callers:** `crates/acpd-ffi`, `crates/acpd-daemon`, and future third-party Rust SDK embedders.
- **Downstream callees:** External ACP CLI subprocesses (via `providers/acp/process.rs`), `spec/` schema & provider YAML manifests.
