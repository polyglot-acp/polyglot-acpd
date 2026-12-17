# `acpd-core::state` — Pure In-Memory Session, Semantic & Branch State Machine

## Domain Scope & Admission Boundary

This top-level domain owns the **pure, deterministic, zero-IO in-memory state machine** for every Polyglot session and its attached side branches (see [ADR 0003](../../../../docs/adr/0003-layered-runtime-architecture-and-turn-snapshots.md)).

### Allowed in `state/`

- `SessionState` and pure state-transition methods returning normalized `Vec<TranscriptDeltaOp>` patches.
- Pure ACP `ParsedSessionUpdate` reduction (`acp_updates.rs`) and L1 -> L2 semantic tool/background aggregation (`semantic.rs`).
- Pure linear mainline reset/undo (`mainline_reset.rs`), side-branch lifecycle & streaming (`branch_lifecycle.rs`), and side-branch landing & merge-group convergence (`branch_landing.rs`).
- Deterministic golden conformance and invariant unit tests (`tests.rs`).

### Explicitly Excluded from `state/`

- **No async runtime, tasks, channels, or locks:** No `tokio`, no `Mutex`, no timers, no sleeps.
- **No external I/O or subprocesses:** Never spawn provider CLIs, touch disk/SQLite, or open network sockets.
- **No ACP JSON-RPC transport or vendor dialect branching:** Those belong in `providers/`.
- **No Hub Protocol envelope routing or approval arbitration:** Those belong in `runtime/` (`engine/`).

## Submodules

- `mod.rs` — `SessionState` struct, module re-exports, and canonical `TranscriptEntry` accessor helpers (`entry_id_of`, `entry_is_detached`, `entry_branch_id`, `set_entry_detached`, `entry_searchable_text`).
- `session.rs` — Core `SessionState` construction, mainline user-prompt insertion, external ledger entry upsert, mainline diff collection, and placeholder title derivation.
- `acp_updates.rs` — Deterministic ACP `session/new`, `session/update`, and `session/prompt` turn-result reducer verified 1:1 against golden NDJSON fixtures.
- `semantic.rs` — Synchronous L1 -> L2 semantic event aggregator tracking foreground tool batches, diff extraction, and detached background tasks (`ADR 0002`).
- `mainline_reset.rs` — Mainline broadcast anchor insertion, `mainline_turns_since_anchor`, `try_reset_mainline` (with closed-interval & first-turn guards), and lossless `undo_mainline_reset` (`ADR 0007`).
- `branch_lifecycle.rs` — Side-branch creation, streaming assistant/thought/tool reduction, telemetry stamping, soft pruning, and pull-on-demand peer/mainline `peek_branch`.
- `branch_landing.rs` — Summarization eligibility stats, single & batch side-branch landing onto canonical `main`, and converged `mergeGroupId` back-stamping (`ADR 0007 v2`).
- `tests.rs` — Golden conformance and pure-state invariant tests.

## Upstream / Downstream Map

- **Upstream callers:** `engine/` (`runtime/`) handlers holding `ManagedSession.state` and `ManagedSession.semantic`.
- **Downstream callees:** `hub` (`protocol`) wire structs, `providers::acp::wire` normalized update types, and `config::BranchLimits` defaults.
