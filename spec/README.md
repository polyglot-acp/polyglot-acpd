# Static Specifications & Conformance Fixtures (`spec/`)

This directory is the language-agnostic source of truth consumed by:
- **`polyglot-acpd`** (Rust — pure stateless-disk ACP compute runtime)
- **`polyglot-server`** (Go — Hub, Relay, Auth/Pairing, Sync, and pluggable Server/Cloud Storage)
- **`polyglot-client`** (Dart / Flutter — Desktop & Mobile UI shell, Desktop native plugins, local Desktop SQLite)
- **Embedded Web Client** (TypeScript — browser/PWA client)

## Artifacts

1. [`hub-protocol-v1.schema.json`](hub-protocol-v1.schema.json) — Draft 2020-12 JSON Schema for the normalized Node ↔ Hub ↔ Client protocol v1:
   - Envelopes, auth/pairing, `node.register` / `node.inventory` / `node.heartbeat` / `node.presence`
   - Projects & worktrees (`projects.*`)
   - Session lifecycle & stateless hydration (`session.create`, `session.hydrate`, `session.update`, `session.delete`, `session.fork`, `session.switch_provider`, `session.entry.append`, `session.diffs.read`, `session.config.set`, `session.goal.control`)
   - Streaming & application-layer sync (`session.subscribe` with `fromSeq`, `session.snapshot`, 16 ms coalesced `session.delta`, `prompt.send` with `clientMessageId` & multimodal `blocks`, `prompt.cancel`, `prompt.queue.control`)
   - Single-winner approvals (`approval.requested`, `approval.decide`, `approval.resolved`)
   - Provider runtime management (`providers.upsert`, `providers.remove`, `provider.probe`, `provider.auth`, `provider.logout`)
   - Cross-session orchestration (`orchestration.send_to_session`) and Desktop Host RPCs (`session.shell`, `shell.highlight`, `shell.complete`, `node.skills.list`, `node.file.read`, `node.file.write`, `node.mcp.call`)
2. [`acp-extensions.schema.json`](acp-extensions.schema.json) — Draft 2020-12 JSON Schema for Standard ACP v1 plus Polyglot's custom RPC & `_meta` extensions (`_session/goal`, `_codex/session/goal_control`, `session/steer`, Grok `_x.ai/*` RPCs & notification aliases, `elicitation/create` & `elicitation/complete`, terminal output deltas, and AIR metadata).
3. [`providers/`](providers/) — External declarative provider manifests:
   - [`antigravity.yaml`](providers/antigravity.yaml)
   - [`codex.yaml`](providers/codex.yaml)
   - [`grok.yaml`](providers/grok.yaml)
4. [`fixtures/`](fixtures/) — Golden recorded ACP NDJSON streams and expected normalized snapshots for cross-language conformance CI:
   - [`agy_session.ndjson`](fixtures/agy_session.ndjson) + [`agy_session.expected.json`](fixtures/agy_session.expected.json)
   - [`extensions_stream.ndjson`](fixtures/extensions_stream.ndjson) + [`extensions_stream.expected.json`](fixtures/extensions_stream.expected.json)
