# `acpd-core::providers::agy` — Antigravity ACP Adapter

Secondary responsibility index for Antigravity (`agy acp`) dialect quirks (`AGENTS.md §2`).

## Empirical Capability Profile (Probed Build: `Antigravity ACP Server 1.5.32`, `ADR 0003`)

| Capability | Support | Notes |
| :--- | :---: | :--- |
| ACP `ephemeral` | No | Upstream sessions persist on disk unless closed/cleaned externally |
| `session/delete` | No | Not advertised |
| `session/close` | Yes | Supported cleanly |
| `session/fork` | Yes | Supported cleanly (enables Path A native branch summarization) |
| `session/resume` / `load` | Yes | Both supported (enables cold side-branch native resume) |

## Files & Responsibilities

- `mod.rs` — Isolates Antigravity-specific ACP quirks:
  - `FORCE_HTTP_MCP`: Antigravity accepts HTTP MCP servers on `session/new` even when `initialize` omits the explicit capability flag.
  - `extract_raw_input_tool_names`: Antigravity emits PascalCase `ToolName` / `Arguments` keys inside MCP `toolCall.rawInput` (and classifies MCP tools as `kind: "execute"`), so permission guards extract tool identifiers case-insensitively through this helper.

## Upstream / Downstream Map

- **Upstream callers:** `providers::supports_http_mcp_for_provider`, `providers::extract_raw_input_tool_names`, and `engine::branch` permission evaluation.
- **Downstream callees:** `serde_json::Value` only.
