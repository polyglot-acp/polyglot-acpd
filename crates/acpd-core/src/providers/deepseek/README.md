# `acpd-core::providers::deepseek` — DeepSeek Harness ACP Adapter

Secondary responsibility index for DeepSeek Harness (`dsh --profile acp`) capability profile (`AGENTS.md §2`).

## Empirical Capability Profile (Probed Build: `deepseek-harness-acp 0.0.1`, `ADR 0003`)

| Capability | Support | Notes |
| :--- | :---: | :--- |
| ACP `ephemeral` | No | Not advertised |
| `session/delete` | No | Not advertised |
| `session/close` | Yes | Supported cleanly |
| `session/fork` | No | Summarization falls back to Path B ephemeral session |
| `session/resume` | Yes | Supported (enables cold side-branch native resume) |

## Files & Responsibilities

- `mod.rs` — Declares DeepSeek / custom ACP harness defaults (`FORCE_HTTP_MCP = false`; relies strictly on negotiated `initialize` capabilities).

## Upstream / Downstream Map

- **Upstream callers:** `providers::supports_http_mcp_for_provider`.
- **Downstream callees:** None.
