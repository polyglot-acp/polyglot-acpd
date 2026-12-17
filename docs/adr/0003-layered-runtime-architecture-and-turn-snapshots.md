# ADR 0003: Layered `acpd-core` Architecture, Host Policy Decoupling, Immutable Turn Snapshots, and Incremental Refactor Plan

- **Status:** Accepted (Implemented across PRs 1–6)
- **Date:** 2026-12-17
- **Repositories:** `polyglot-acpd` (primary), with downstream wire sync to `polyglot-server`, `polyglot-client`, `polyglot-web` in Phase 6
- **Related:** [ADR 0001](./0001-node-file-transfer-protocol.md), [ADR 0002](./0002-semantic-events-steering-and-fifo-queue.md), `polyglot-server` ADR 0003 (Three-Track Cloud Execution), `polyglot-client` ADR 0007 (Linear Mainline & Side Branches)

---

## Context

`polyglot-acpd` serves three concrete delivery roles from one stateless-disk Rust core (`acpd-core`):

1. **Desktop FFI (`acpd-ffi`)**: Embedded directly into `polyglot-client` Desktop (zero IPC hop, low memory, deterministic delta coalescing).
2. **Cloud / Sidecar Daemon (`acpd-daemon`)**: Runs identically inside isolated Cloud Worker sandboxes (`--connect-ws`) or single-operator UDS sidecars bridged to `polyglot-server` (Go). Infrastructure containers/MicroVMs own OS sandboxing; `acpd` stays uniform across Desktop and Cloud Workers with no `sandbox-flavored` fork.
3. **Future Embeddable SDK (`acpd-core`)**: Reusable multi-agent ACP orchestration runtime for external hosts.

After rapid delivery of ADR 0007 (side branches, Turn Graph, multi-model convergence, reset/undo), three structural issues surfaced:

1. **Monolithic files and unclear module naming**: `engine/branch.rs` (~148 KB) and `reducer/branch.rs` (~89 KB) accumulate unrelated concerns (process spawning, permission policies, summarization, disposal, reset/undo), while names like `reducer/` and `engine/` obscure their actual systems roles (`state/` and `runtime/`).
2. **Scattered vendor quirks & hardcoded Polyglot policies**: Provider-specific ACP quirks (`agy` PascalCase `Arguments`/`ToolName` and `kind: "execute"` MCP tools, `codex` `/status` quota & `session/delete`, `grok` `_x.ai/*`) and Polyglot-specific rules (`polyglot_*` MCP allowlists, branch system prompts) are woven into core engine code.
3. **Upstream ACP lifecycle fragmentation & flat text-only landing**:
   Live capability probes (zero LLM quota) across all four actively integrated ACP agents revealed that upstream session lifecycle support is minimal:

| Provider (Probed Build) | ACP `ephemeral` | `session/delete` | `session/close` | `session/fork` | `session/resume` |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Codex** (`@agentclientprotocol/codex-acp 2.16.1`) | No | Yes | Yes | Yes | Yes (+ `loadSession`) |
| **Antigravity** (`Antigravity ACP Server 1.5.32`) | No | No | Yes | Yes | Yes (+ `load`) |
| **DeepSeek** (`deepseek-harness-acp 0.0.1`) | No | No | Yes | No | Yes |
| **Grok** (`grok agent stdio`) | No | No | Yes | No | Yes (+ `loadSession`) |

   Key implications from this empirical matrix:
   - **Lowest common denominator is `{ list, resume, close }`**: `ephemeral` is supported by 0/4 over ACP and `session/delete` by 1/4. Core correctness MUST treat upstream ACP sessions as disposable compute handles while Polyglot's canonical store remains the single source of truth.
   - **Cold side-branch recovery can leverage `session/resume` (4/4)**: Long-lived interactive side branches that go cold after hours currently jump straight to `session/new` + text handoff instead of attempting native `session/resume` first.
   - **Mainline landing must be self-contained and Turn-oriented**: Landing currently writes only a plain-text `AssistantMessage` (`summary_of_branch_id`), leaving `Thought` and `ToolCall` entries attached to the side branch. Dynamically reading branch entries to render mainline fails once Cloud Workers terminate, branches are lazily loaded/pruned, or landed branches are reopened for new turns. Moreover, any executed logical Turn (including tool-only or aborted turns without final prose) must be representable without failing with `empty_branch`.

---

## Decision

### 1. Target Four-Domain Architecture (`crates/acpd-core/src/`)

Keep **Hub Protocol v1** intact and backward-compatible (additive optional fields only), and reorganize `acpd-core` into four crisp domains plus focused shared infrastructure, governed by [AGENTS.md](../../AGENTS.md):

```text
crates/acpd-core/src/
├── protocol/        # (formerly hub/) Hub Protocol v1 wire structs, envelopes, commands
├── config/          # Centralized RuntimeConfig & pluggable HostPolicy (zero magic constants)
├── providers/       # All external CLI & ACP transport/quirk isolation
│   ├── agy/         # Antigravity quirks (PascalCase args, MCP tool kinds, CLI quota)
│   ├── codex/       # Codex quirks (session/delete, /status quota, steering)
│   ├── grok/        # Grok quirks (_x.ai/* RPCs, billing, ask_user_question)
│   ├── deepseek/    # DeepSeek harness capabilities
│   └── acp/         # Generic JSON-RPC transport, process tree, ACP wire parser & client
├── state/           # (formerly reducer/) Pure in-memory, zero-IO session & branch state machine
│   ├── session.rs
│   ├── acp_updates.rs
│   ├── semantic.rs
│   ├── mainline_reset.rs
│   ├── branch_lifecycle.rs
│   └── branch_landing.rs
├── runtime/         # (formerly engine/) Async orchestrator: process pool, turns, branches, approvals
│   ├── session.rs
│   ├── prompt.rs
│   ├── approval.rs
│   ├── connection.rs
│   ├── inventory.rs
│   ├── branch/
│   │   ├── dispatch.rs
│   │   ├── followup.rs
│   │   ├── landing.rs
│   │   ├── summarize.rs
│   │   ├── permission.rs
│   │   └── disposal.rs
│   └── transfer.rs
├── sync/            # Coalescer (16ms batching), delta ring buffer, idempotency window
└── transfer/        # Chunked file transfer engine
```

### 2. Three Branch Semantics Upgrades Absorbed During Refactor

1. **Pluggable `HostPolicy` & `RuntimeConfig` (PR 2)**:
   - Extract all timeouts, buffer sizes, fan-out caps, truncation limits, Polyglot MCP allowlists/denylists, and branch system directives out of runtime logic into injected `RuntimeConfig` and `HostPolicy` structs (with Polyglot defaults provided cleanly in one place).
2. **Cold Side-Branch Native `session/resume` First (PR 5)**:
   - When a user follows up on a cold side branch whose live handle expired (e.g., hours later or after restart), `runtime/branch/followup.rs` attempts `session/resume` using the recorded `branch_handles` `acp_session_id` before falling back to `session/new` + `cold_context` summary replay.
3. **Self-Contained Immutable `landedTrace` Snapshot & Logical Turn Landability (PR 6)**:
   - Add an optional `landedTrace` field to mainline landed `AssistantMessage` entries in Hub Protocol v1 (100% additive/backward-compatible).
   - On single-turn landing (including tool-only or aborted turns with empty prose), freeze the branch's executed `Thought` and `ToolCall` steps into `landedTrace` on the committed mainline entry.
   - Redefine empty-branch validation to check for **any executed Turn activity** (`AssistantMessage`, `Thought`, or `ToolCall`) rather than requiring non-empty prose text.
   - Mainline becomes 100% self-contained across Cloud Worker teardown, `worker` <-> `direct` track switches, branch pruning, and branch reopening.

---

## Incremental PR Roadmap

Each PR is independently reviewable, keeps `acpd-ffi` and `acpd-daemon` green, and enforces the two-tier README and documentation rules in [AGENTS.md](../../AGENTS.md):

| PR | Scope | Key Deliverables |
| :---: | :--- | :--- |
| **PR 1** | Charter & Blueprint *(this PR)* | Add `AGENTS.md`, `docs/adr/0003-...md`, update `CONTRIBUTING.md`. Zero runtime code risk. |
| **PR 2** | `config/` & `HostPolicy` | Centralize runtime knobs/timeouts/limits; extract Polyglot MCP allowlists and branch prompts into injectable `HostPolicy`; add `config/README.md`. |
| **PR 3** | `providers/` Isolation | Consolidate ACP transport, process management, manifest loader, and per-provider quirk adapters (`providers/agy`, `providers/codex`, `providers/grok`, `providers/deepseek`) with full two-tier READMEs and caller/callee annotations. |
| **PR 4** | `reducer/` -> `state/` Split | Rename `reducer/` to `state/`, split 89 KB `branch.rs` into focused pure-state modules with entity/field provenance docs and deterministic invariant tests. |
| **PR 5** | `engine/` -> `runtime/` Split + Cold `session/resume` | Rename `engine/` to `runtime/`, split 148 KB `branch.rs` into `runtime/branch/*`, wire native `session/resume`-first cold branch recovery, and eliminate timing-dependent flaky tests. |
| **PR 6** | `hub/` -> `protocol/` + `landedTrace` Snapshot | Rename `hub/` to `protocol/`, document all wire entities/fields, add additive `landedTrace` snapshot & logical Turn empty-check in `spec/` + golden fixtures, followed by thin sync PRs in `polyglot-server`, `polyglot-client`, and `polyglot-web`. |
