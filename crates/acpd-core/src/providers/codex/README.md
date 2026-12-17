# `acpd-core::providers::codex` — Codex ACP Adapter

Secondary responsibility index for Codex (`@agentclientprotocol/codex-acp`) dialect quirks (`AGENTS.md §2`).

## Empirical Capability Profile (Probed Build: `codex-acp 2.16.1`, `ADR 0003`)

| Capability | Support | Notes |
| :--- | :---: | :--- |
| ACP `ephemeral` | No | Upstream tracking issue `#448`; not yet exposed on `session/new` |
| `session/delete` | Yes | Only currently integrated provider supporting upstream session deletion |
| `session/close` | Yes | Supported cleanly |
| `session/fork` | Yes | Supported cleanly (enables Path A native branch summarization) |
| `session/resume` / `loadSession` | Yes | Both supported (enables cold side-branch native resume) |

## Files & Responsibilities

- `mod.rs` — Isolates Codex-specific ACP constants and quirks:
  - `FORCE_HTTP_MCP`: Codex accepts HTTP MCP servers on `session/new` even when `initialize` omits the explicit flag.
  - `LEGACY_GOAL_CONTROL_METHOD`: Fallback RPC name (`_codex/session/goal_control`) tried when `_session/goal` returns `-32601 Method not found`.

## Upstream / Downstream Map

- **Upstream callers:** `providers::supports_http_mcp_for_provider` and `providers::acp::client::AcpClient::control_goal`.
- **Downstream callees:** None (zero external dependencies).
