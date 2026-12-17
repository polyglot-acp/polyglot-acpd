# `acpd-core::providers::grok` — Grok Build (`_x.ai/*`) ACP Adapter

Secondary responsibility index for Grok Build (`grok agent stdio`) dialect quirks (`AGENTS.md §2`).

## Empirical Capability Profile (Probed Build: `grok agent stdio`, `ADR 0003`)

| Capability | Support | Notes |
| :--- | :---: | :--- |
| ACP `ephemeral` | No | Not advertised |
| `session/delete` | No | Not advertised |
| `session/close` | Yes | Supported cleanly |
| `session/fork` | No | Summarization falls back to Path B ephemeral session |
| `session/resume` / `loadSession` | Yes | Both supported (enables cold side-branch native resume) |

## Files & Responsibilities

- `mod.rs` — Isolates all Grok Build `_x.ai/*` ACP protocol extensions:
  - `ASK_USER_QUESTION_METHOD`: Incoming interactive question RPC (`_x.ai/ask_user_question`).
  - `SESSION_UPDATE_ALIASES` & `is_session_update_method`: Vendor aliases `_x.ai/session/update` and `_x.ai/session_notification`.
  - `GrokAskUserQuestionParams` / `GrokAskUserQuestionResult`: Wire structs for Grok's custom question prompt protocol.
  - `normalize_grok_ask_user_question` / `encode_grok_ask_user_response`: Bidirectional translation between Grok's question wire format and standard ACP `ElicitationRequest` / `ElicitationResponse`.

## Upstream / Downstream Map

- **Upstream callers:** `providers::is_session_update_notification`, `providers::is_interactive_question_rpc`, `providers::acp::wire` (re-export), and `engine::approval` (handling `_x.ai/ask_user_question`).
- **Downstream callees:** `providers::acp::wire::{ElicitationRequest, ElicitationResponse}` and `serde_json`.
