# `acpd-core::runtime` — Async Multi-Session & Side-Branch Compute Orchestrator

## Domain Scope & Admission Boundary

This top-level domain is the **async orchestration engine** (`AcpdEngine`) shared identically by `acpd-ffi` (Desktop embedded) and `acpd-daemon` (Cloud Worker `--connect-ws` / UDS sidecar) — see [ADR 0003](../../../../docs/adr/0003-layered-runtime-architecture-and-turn-snapshots.md).

### Allowed in `runtime/`

- Hub Protocol v1 inbound command routing (`AcpdEngine::handle_envelope`) and outbound envelope broadcasting (`session.delta`, `ack`, `error`, `node.inventory`).
- Async subprocess pool & live ACP connection lifecycle (mainline 3-tier cold resume, side-branch native `session/resume` / `session/fork` / `session/new` orchestration).
- Prompt dispatch, FIFO queuing, mid-turn steering (`ADR 0002`), single-winner approval arbitration, provider probing/auth/query RPCs, and file-transfer command routing.
- Event-driven delta coalescer background flushing.

### Explicitly Excluded from `runtime/`

- **No disk database or SQLite persistence:** `acpd-core` is strictly stateless-disk; host control planes own durable storage and hydrate via `session.hydrate`.
- **No pure transcript/branch state-machine algorithms:** Pure state transitions belong in `state/` (`SessionState`).
- **No raw ACP JSON-RPC framing or per-vendor dialect quirks:** Those belong in `providers/`.
- **No hardcoded timeouts, limits, or host-specific MCP/prompt rules:** Those belong in `config::{RuntimeConfig, HostPolicy}`.

## Submodules

- `mod.rs` — `AcpdEngine`, `EngineConfig`, `ManagedSession`, `LiveAgentHandle`, `AgentTransportFactory`, command dispatch loop, and coalescer flusher.
- `session.rs` — Session CRUD, stateless hydration, forking, provider switching, subscriptions, snapshots, and handoff summary builders.
- `connection.rs` — Mainline live ACP subprocess attachment, 3-tier cold resume waterfall, preference hydration, and mainline peer event pump.
- `prompt/` — Mainline prompt dispatch, FIFO queue control, mid-turn steering (`Tier-1` native & `Tier-2` boundary interrupt), compaction, settlement, cancellation, and cross-session delegation (see [`prompt/README.md`](./prompt/README.md)).
- `approval.rs` — Single-winner arbitration for ACP permissions, elicitations, and vendor interactive questions.
- `inventory.rs` — Provider capability probing cache, `node.register` / `node.inventory` envelope construction, and config option projection.
- `provider.rs` — `provider.{upsert,remove,probe,auth,logout,query}` command handlers.
- `transfer.rs` — `node.file_transfer.*` command handlers delegating to `crate::transfer::FileTransferManager`.
- `reaper.rs` — Diagnostic backstop idle reaper (`reap_idle_once`, `resource_telemetry`, `session.evicted` emission, and hourly transfer staging pruning; see [ADR 0006](../../../../docs/adr/0006-engine-resource-lifecycle-and-backstop-reaper.md)).
- `branch/` — Parallel side-branch broadcast, follow-up cold resume, landing, summarization, permission guards, and disposal (see [`branch/README.md`](./branch/README.md)).

## Upstream / Downstream Map

- **Upstream callers:** `acpd-ffi` (Desktop C-ABI bridge), `acpd-daemon` (UDS / WebSocket server & Cloud Worker outbound client), and future SDK hosts.
- **Downstream callees:** `config/`, `mcp/`, `providers/`, `state/`, `hub/` (`protocol/`), `coalescer`, `sync`, and `transfer`.
