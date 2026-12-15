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
4. [`fixtures/`](fixtures/) — Golden recorded ACP NDJSON streams and Hub Protocol v1 envelopes for cross-language contract tests (no codegen required):
   - [`agy_session.ndjson`](fixtures/agy_session.ndjson) + [`agy_session.expected.json`](fixtures/agy_session.expected.json)
   - [`extensions_stream.ndjson`](fixtures/extensions_stream.ndjson) + [`extensions_stream.expected.json`](fixtures/extensions_stream.expected.json)
   - [`hub_protocol_v1_golden.json`](fixtures/hub_protocol_v1_golden.json) — schema-validated Hub Protocol v1 request/event fixtures consumed by `polyglot-acpd`, `polyglot-server`, `polyglot-client`, and `polyglot-web` contract tests

## Cross-Repo Normative Invariants (All 4 Repos)

### 1. Turn & Tool Settlement Contract
- **Engine (`polyglot-acpd`):**
  - While `session/prompt` is active, async/background tool calls remain `in_progress` and background/daemon OS processes are never interrupted by settlement logic.
  - Once a turn actually terminates (`end_turn`, `cancelled`, turn error, or unexpected `PeerEvent::Closed`), the engine MUST settle every open streaming `thought` / `assistant_message` (`entry_finalize`) and every lingering `pending` / `in_progress` `tool_call` (`tool_call_patch`: `completed` on normal `end_turn`, `failed` on `cancelled` / error / disconnect) before emitting the terminal `status_update`.
  - Late `tool_call_update` notifications arriving in subsequent turns MUST still patch the existing entry by `toolCallId`.
  - Raw ACP parsers normalize provider status aliases (`running`/`active`/`executing` → `in_progress`; `done`/`success`/`finished` → `completed`; `error`/`cancelled`/`aborted`/`denied`/`rejected` → `failed`) and infer terminal status from `_meta.terminal_exit.exit_code` when `status` is omitted.
- **Consumers (`polyglot-client`, `polyglot-web`):**
  - Consumers MUST treat `status: "idle"` or `status: "error"` on `session.snapshot`, `status_update`, and `node.inventory` as authoritative settlement barriers: defensively clearing stale `isStreaming: true` / uncompleted `thought` entries and settling stale historical `pending` / `in_progress` tool calls for backward compatibility with older desktop hosts.

### 2. Busy-Turn Dispatch & Queue Parity Contract
- Clients (`polyglot-client`, `polyglot-web`) MUST keep the prompt composer interactive during `running` turns and expose:
  - **Enqueue** (`prompt.send` with `dispatchMode: "enqueue"`) to append follow-up prompts that auto-drain on turn completion;
  - **Steer** (`prompt.send` with `dispatchMode: "steer"`) for mid-turn native steering (or automatic cancel + front-of-queue fallback);
  - **Cancel** (`prompt.cancel`) as an independent stop control;
  - **Queue Control** (`prompt.queue.control`: `pause`, `resume`, `promote`, `remove`, `clear`, `reorder`, `update`) synchronized via `session.snapshot.queuedPrompts` and `queue_replace` deltas.

