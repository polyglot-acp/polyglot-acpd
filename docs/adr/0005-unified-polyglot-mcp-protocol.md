# ADR 0005: Unified Standard Polyglot MCP Protocol (`acpd-core::mcp`)

- **Status:** Accepted
- **Date:** 2026-12-25
- **Repositories:** `polyglot-acpd` (Single Source of Truth), consumed by `polyglot` (Desktop), `polyglot-mobile` (PDA), and future Web / Cloud Nodes
- **Related:** [ADR 0003](./0003-layered-runtime-architecture-and-turn-snapshots.md), [ADR 0004](./0004-unified-compaction-and-segment-telemetry.md)

---

## Context

Prior to this change, the `polyglot_app` Model Context Protocol (MCP) server was hand-maintained in two separate Dart implementations:

- Desktop: `polyglot/app/lib/infra/polyglot_local_api_server.dart`
- Mobile PDA: `polyglot-mobile/lib/state/pda_mcp_tool_definitions.dart` + `pda_mcp_server.dart` + `pda_mcp_app_dispatch.dart`

This duplication produced concrete schema drift and production regressions:

1. **Missing `initialize.instructions` and blocking dispatch footgun:** Neither implementation returned `initialize.instructions`, and `polyglot_send_to_session.waitForTurn` did not warn agents against synchronously blocking a parent turn on long-running work (coding, debugging, builds, multi-step workflows). Agents routinely set `waitForTurn: true` for long tasks, freezing the parent turn until timeout.
2. **Broken permission symmetry across session creation paths:** Mobile exposed `bypassPermissions` on `polyglot_create_session`, Desktop omitted it on `polyglot_create_session`, and **both** Desktop and Mobile omitted `bypassPermissions` on `polyglot_send_to_session` (implicit session creation when `sessionId` is omitted). `acpd-core`'s `SendToSessionRequest` likewise lacked `bypass_permissions`, forcing callers to either lose permission policy or split into two tool calls.
3. **Schema & description drift across devices:** Many Mobile tool properties lacked `description` strings entirely; Desktop and Mobile diverged on `polyglot_set_cot_visibility` (`scope` / `sessionId` existed only on Mobile) and duplicated JSON-RPC 2.0 dispatch and argument validation logic.
4. **Blurred boundary between core orchestration and host-specific UI/device tools:** UI toggles (`polyglot_set_cot_visibility`, `polyglot_set_ui_mode`) and device-native tools (Android `pu_*` Phone Use) were interleaved with cross-platform session/project orchestration rather than mounted through an explicit extension boundary.

---

## Decision

### 1. Establish `acpd-core::mcp` as the Single Source of Truth

Introduce a dedicated top-level domain module `crates/acpd-core/src/mcp/` owning the standard Polyglot MCP protocol definition and transport-agnostic JSON-RPC 2.0 router:

- **Canonical Schema Registry (`mcp/registry.rs`):**
  - Owns all 19 cross-platform core orchestration tools (`polyglot_list_nodes`, `polyglot_list_projects`, `polyglot_add_project`, `polyglot_update_project`, `polyglot_remove_project`, `polyglot_list_worktrees`, `polyglot_create_worktree`, `polyglot_list_sessions`, `polyglot_create_session`, `polyglot_update_session`, `polyglot_delete_session`, `polyglot_read_session`, `polyglot_search_sessions`, `polyglot_read_session_diffs`, `polyglot_send_to_session`, `polyglot_branch_fanout`, `polyglot_branch_return`, `polyglot_branch_peek`, `polyglot_set_reasoning_effort`).
  - Automatically injects the canonical `nodeId` routing property onto every core tool except `polyglot_list_nodes`, and enforces the safe reasoning-effort lower bound (`is_disabling_reasoning_effort` rejecting `"none"`, `"off"`, `"disabled"`, `"0"`, and zero-token budgets).
  - Also owns the independent `polyglot_plan` (`update_plan`) MCP server specification (`McpPlanServerSpec`, kept strictly separate from `polyglot_app` so side branches continue stripping `polyglot_plan` cleanly) together with the canonical `PLAN_PROTOCOL_INSTRUCTION` and `MAINLINE_BRANCH_SYSTEM_INSTRUCTION_TEMPLATE` prompt templates.
  - Guarantees every registered tool and every parameter carries a non-empty, semantically clear `description`.
  - Publishes the authoritative `initialize.instructions` guide covering:
    - **Async-First Dispatch Rule:** Long-running tasks (coding, debugging, builds, installs, multi-step workflows) MUST use `waitForTurn: false` and inspect progress non-blockingly via `polyglot_read_session`. `waitForTurn: true` is reserved strictly for short probes expected to finish in `<15s` with a tight `timeoutSec`.
    - **Permission Symmetry & Inheritance Rule:** Documents the exact shared session-creation parameter set (`bypassPermissions`, `agentId`, `workspacePath`, `projectId`, `nodeId`, `title`) and inheritance semantics.
    - **Canonical JSON Examples:** Concrete call snippets for async dispatch, non-blocking progress inspection, and short synchronous probes.
- **Explicit Session Creation Symmetry, Permission Inheritance & No-Escalation Ceiling:**
  - `polyglot_create_session` and `polyglot_send_to_session` (implicit session creation when `sessionId` is omitted) share an identical core session-creation parameter block (`bypassPermissions`, `agentId`, `workspacePath`, `projectId`, `nodeId`, `title`) constructed from a single shared schema builder.
  - **Inheritance & no-escalation semantics (`resolve_session_bypass_permissions` / `resolve_implicit_bypass_permissions`):**
    - Explicit `bypassPermissions: false` always downgrades to interactive approvals.
    - Explicit `bypassPermissions: true` is permitted ONLY for trusted non-session callers or callers already running with `bypassPermissions: true`. An approval-gated calling session (`caller_bypass_permissions == Some(false)`, or a session-scoped caller without verified bypass privilege) CANNOT escalate a child session or side branch to `bypassPermissions: true` (rejected with `403` `permission_escalation_denied`).
    - Omitted (`None`) on `polyglot_send_to_session` implicit creation **inherits** the calling session's `bypassPermissions` policy (`caller_bypass_permissions.unwrap_or(false)`). When forwarding to a remote node (`McpTargetRoute::RemoteNode`), the router materializes the resolved `bypassPermissions` value into `invocation.arguments` so remote nodes preserve caller policy without local session-table lookup.
    - Omitted (`None`) on `polyglot_create_session` defaults to `false`.
  - `protocol::SendToSessionRequest` (synced in `spec/hub-protocol-v1.schema.json`) and `runtime::AcpdEngine::handle_send_to_session` add optional `bypass_permissions: Option<bool>` enforcing the same no-escalation and implicit-creation invariants (`current_mode_id`, blank `agentId`/`title` normalization, and incremental `node.inventory` emission).

### 2. Clean Core vs. Host Extension Capability Boundary (`mcp/delegate.rs`, `mcp/extensions.rs`)

`acpd-core` MUST NEVER hard-couple Desktop/Mobile UI state or platform automation into Rust core orchestration. Instead, `PolyglotMcpServer` separates execution behind two clean async delegate traits:

- **`McpCoreDelegate`:** Executes the 19 standard core orchestration tools after `PolyglotMcpServer` completes JSON-RPC framing, schema validation, alias normalization, side-branch fan-out guardrails, reasoning-effort lower-bound checks, and permission-inheritance resolution (`McpCoreInvocation`).
- **`HostExtensionBridge`:** Optional pluggable host capability bridge mounted per platform:
  - Advertises platform-specific extension tool definitions (`extension_tools()`), validated at registry build time so extensions cannot collide with reserved `polyglot_*` core names.
  - Dispatches calls for those extension tools (`invoke_extension_tool()`).
  - Defaults to `NoopHostExtensionBridge` for headless `acpd-daemon` / Cloud Worker nodes and neutral SDK embedders.
- **Opt-In Standard Extension Schemas (`mcp/extensions.rs`):** Provides canonical reusable tool schemas for common first-party UI extensions (`polyglot_set_cot_visibility` with unified `sessionId` + `scope: "session" | "global"`, and `polyglot_set_ui_mode`) so Desktop and Mobile do not hand-copy extension schemas while keeping them strictly opt-in outside core orchestration.

### 3. Transport-Agnostic Router & FFI Bridge

- `PolyglotMcpServer::handle_json_str` / `handle_value` processes MCP JSON-RPC 2.0 (`initialize`, `ping`, `tools/list`, `tools/call`, and notifications) purely over typed values without binding to any specific HTTP library, enforcing protocol-level guards (read-only side-branch write denial, side-branch fan-out depth, cross-session delegation depth/cycle/self-dispatch prevention, and no-escalation checks) identically across Desktop loopback HTTP, Mobile loopback HTTP, stdio proxies, and Relay Hub `node.mcp.call` forwarding.
- `McpProtocolConfig` externalizes all protocol knobs (default/min/max `timeoutSec`, short-probe threshold, fan-out & delegation caps, and pagination min/default/max bounds) in `config/runtime.rs` with zero ungrounded magic constants in business logic (`AGENTS.md §3`).
- `acpd-ffi` exports `acpd_mcp_protocol_spec_json` (including `coreTools`, `standardExtensionTools`, `instructions`, independent `planServer`, `planProtocolInstruction`, and `mainlineBranchSystemInstruction`), `acpd_mcp_validate_tool_call_json` (core-only, enforcing opt-in extension isolation and reasoning-effort lower-bound validation), and `acpd_mcp_validate_tool_call_with_extensions_json` (explicit host-mounted standard extensions) so Flutter Desktop and Mobile can immediately consume the Rust SoT schemas, `initialize.instructions`, system prompt templates, and argument validation incrementally over existing `dart:ffi`.

---

## Consequences

- **Zero cross-device schema drift:** Desktop, Mobile, Web, and Cloud Nodes share one normative schema registry, one `initialize.instructions` document, and one parameter validator.
- **Regression-proof invariants:** Deterministic contract tests in `crates/acpd-core/tests/mcp_contract.rs` assert documentation completeness, strict parameter symmetry between `polyglot_create_session` and `polyglot_send_to_session`, and full JSON-RPC `initialize` -> `tools/list` -> `tools/call` routing/error semantics on every `cargo test`.
- **Clean incremental migration:** Clients can first swap out hand-written tool schemas and `initialize.instructions` via `acpd_mcp_protocol_spec_json`, then route `tools/call` through the shared MCP router while retaining only thin platform-specific callbacks.
