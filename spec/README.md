# Static Specifications & Codegen (`spec/`)

This directory is the language-agnostic source of truth consumed by:
- **`polyglot-acpd`** (Rust)
- **`polyglot-server`** (Go)
- **`polyglot-client`** (Dart / Flutter)
- **Embedded Web Client** (TypeScript)

## Planned Artifacts
1. `hub-protocol-v1.schema.json` — Top-level Node ↔ Hub ↔ Client WebSocket/REST protocol contract.
2. `acp-extensions.schema.json` — Standard ACP types plus Polyglot's custom RPC & `_meta` extensions.
3. `providers/*.yaml` — Static provider manifests (`antigravity.yaml`, `codex.yaml`, `grok.yaml`).
4. `fixtures/*.ndjson` — Golden recorded ACP traffic and expected normalized snapshots for cross-language CI conformance.
5. `codegen/` — Deterministic generators producing typed models/validators from the JSON Schemas above.
