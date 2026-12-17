# `acpd-core::runtime::branch` — Parallel Side-Branch & Mainline Reset Orchestration

Secondary responsibility index for side-branch async orchestration (`AGENTS.md §2`, `ADR 0007`, `ADR 0003 §2.2`).

## Files & Responsibilities

- `mod.rs` — `SideBranchRunParams`, mainline reset (`session.mainline.reset`) and lossless undo (`session.mainline.undo_reset`) handlers, and re-exports of permission helpers.
- `dispatch.rs` — Parallel fan-out broadcast (`session.branch.broadcast`), manual fork (`session.branch.fork`), side-branch subprocess turn execution (`run_side_branch_turn`: native `session/resume` -> `session/fork` -> `session/new` ladder), live branch event pump, and model label extraction helpers.
- `followup.rs` — Interactive multi-turn follow-ups (`session.branch.send`: hot handle reuse, cold native `session/resume` recovery, and `root -> anchor -> branchTip` handoff fallback), Turn Graph curation (`session.branch.update`), restoration (`session.branch.restore`), and pull-on-demand peek (`session.branch.peek`).
- `landing.rs` — Single (`session.branch.land`) and parallel batch (`session.branch.land_batch`) landing orchestration coordinating summarization, state commit, and optional upstream disposal.
- `summarize.rs` — Natural-voice branch summarization for multi-turn or oversized branches (Path A native `session/fork` with immediate close+delete, Path B ephemeral `session/new`, degrading cleanly to verbatim on error/timeout).
- `permission.rs` — Host-policy-driven MCP server sanitization, `/branches/<branchId>` URL scoping, branch context directives, and side-branch permission enforcement (`reject_once` preferred over destructive `cancelled`).
- `disposal.rs` — In-flight turn cancellation (`session.branch.cancel`), soft pruning (`session.branch.prune`), and capability-driven terminal upstream disposal (`session.branch.dispose`: `session/close` + conditional `session/delete`).

## Upstream / Downstream Map

- **Upstream callers:** `crate::runtime::AcpdEngine::handle_envelope`.
- **Downstream callees:** `crate::state::{mainline_reset, branch_lifecycle, branch_landing}`, `crate::config::{RuntimeConfig, HostPolicy}`, `crate::providers::{acp, supports_http_mcp_for_provider, is_session_update_notification, is_interactive_question_rpc, extract_raw_input_tool_names}`.
