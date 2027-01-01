# `acpd-core::config` — Runtime Configuration & Host Policy

## Domain Scope & Admission Boundary

This top-level domain is the **sole authorized home** for runtime operational knobs and host-specific behavioral policies inside `acpd-core` (see [ADR 0003](../../../../docs/adr/0003-layered-runtime-architecture-and-turn-snapshots.md) and [AGENTS.md](../../../../AGENTS.md) §3).

### Allowed in `config/`

- Externalized timeout budgets, retry/backoff delays, buffer/channel caps, fan-out limits, and truncation budgets (`RuntimeConfig`, `TimeoutBudget`, `BranchLimits`, `RuntimeLimits`).
- Injectable host-application policies that keep `acpd-core` embeddable as a neutral SDK (`HostPolicy`: MCP server sanitization rules, read-only tool allowlists/denylists, XML context tag names, and branch guidance prompt templates).
- Pure value structs, constructors (`Default`, `HostPolicy::polyglot()`, `HostPolicy::minimal()`), and deterministic policy predicate helpers.

### Explicitly Excluded from `config/`

- **No I/O or environment parsing at arbitrary call sites:** Do not spawn processes, read disk files, or access network sockets here.
- **No ACP wire types or provider-specific protocol quirks:** Those belong in `protocol/` and `providers/`.
- **No mutable session/branch state transitions:** Those belong in `state/` (`reducer/`).
- **No async orchestration or `tokio` tasks:** Those belong in `runtime/` (`engine/`).

## Submodules

- `runtime.rs` — `RuntimeConfig`, `TimeoutBudget`, `BranchLimits`, `RuntimeLimits`, `TelemetryConfig`, `McpProtocolConfig`, `ExternalMcpBridgeConfig`, and `IdleReaperConfig` (all operational limits, timeout budgets, backstop reaper defaults, external MCP keyring Data Plane bounds, and MCP protocol bounds).
- `host_policy.rs` — `HostPolicy` (Polyglot-specific vs. minimal SDK policy presets, MCP sanitization/scoping rules, permission allowlists, and branch prompt directives).

## Upstream / Downstream Map

- **Upstream callers:** `acpd-ffi`, `acpd-daemon`, SDK embedders constructing `EngineConfig`, and `engine/` (`runtime/`) modules reading runtime budgets and host policies.
- **Downstream callees:** `hub::BranchReturnPolicy` (for policy-aware branch directive selection) and Rust `std` only. Zero transport, provider, or storage dependencies.
