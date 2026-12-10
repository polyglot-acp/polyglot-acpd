# Static Specifications & Codegen (`spec/`)

This directory is the language-agnostic source of truth consumed by:
- **`polyglot-acpd`** (Rust)
- **`polyglot-server`** (Go)
- **`polyglot-client`** (Dart / Flutter)
- **Embedded Web Client** (TypeScript)

## Artifacts

1. [`hub-protocol-v1.schema.json`](hub-protocol-v1.schema.json) — Draft 2020-12 JSON Schema for the normalized Node ↔ Hub ↔ Client protocol v1 (envelopes, auth/pairing, `node.register`/`node.inventory`/`node.heartbeat`, projects & worktrees, lazy session headers, 16 ms coalesced `TranscriptEntry` deltas, single-winner approval arbitration, prompt dispatch, and cross-session orchestration).
2. [`acp-extensions.schema.json`](acp-extensions.schema.json) — Draft 2020-12 JSON Schema for Standard ACP v1 plus Polyglot's custom RPC & `_meta` extensions (`_session/goal`, `_codex/session/goal_control`, `session/steer`, Grok `_x.ai/*` RPCs & notification aliases, `elicitation/create` & `elicitation/complete`, terminal output deltas, and AIR metadata).
3. [`providers/`](providers/) — Declarative provider manifests extracted from `polyglot-client`:
   - [`antigravity.yaml`](providers/antigravity.yaml)
   - [`codex.yaml`](providers/codex.yaml)
   - [`grok.yaml`](providers/grok.yaml)
4. [`fixtures/`](fixtures/) — Golden recorded ACP NDJSON streams and expected normalized snapshots for cross-language conformance CI:
   - [`agy_session.ndjson`](fixtures/agy_session.ndjson) + [`agy_session.expected.json`](fixtures/agy_session.expected.json)
   - [`extensions_stream.ndjson`](fixtures/extensions_stream.ndjson) + [`extensions_stream.expected.json`](fixtures/extensions_stream.expected.json)
5. `codegen/` — Planned deterministic generators producing typed models/validators from the JSON Schemas above.
