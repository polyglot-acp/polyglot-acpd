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
3. [`knowledge-v1.schema.json`](knowledge-v1.schema.json) — Draft 2020-12 JSON Schema for the ADR 0016 Unified Knowledge & Session Taxonomy Substrate covering both Stage 1 (`SourceAnchor`, `TopicFolder`, `FolderPolicy`, `TagEntry`, `TagAlias`, `SessionOverlay`, `CurationPatch`, `KnowledgeSnapshot`, and the 7 stateless C2C WS relay envelopes: `knowledge.snapshot.req/res`, `knowledge.patches.req/res`, `knowledge.patch.commit.req/res`, `knowledge.changed`) and Stage 2 Wave 4B Knowledge Base extensions (`KnowledgeCard` with `atomic` / `moc` kinds, `KnowledgeEdge` with `belongs_to_moc` / `related_to` / `supersedes` / `contradicts`, optional `cards`/`edges` snapshot arrays, and `upsert_card` / `delete_card` / `upsert_edge` / `delete_edge` patch ops).
4. [`providers/`](providers/) — External declarative provider manifests:
   - [`antigravity.yaml`](providers/antigravity.yaml)
   - [`codex.yaml`](providers/codex.yaml)
   - [`grok.yaml`](providers/grok.yaml)
5. [`fixtures/`](fixtures/) — Golden recorded ACP NDJSON streams and Hub Protocol v1 envelopes for cross-language contract tests (no codegen required):
   - [`agy_session.ndjson`](fixtures/agy_session.ndjson) + [`agy_session.expected.json`](fixtures/agy_session.expected.json)
   - [`extensions_stream.ndjson`](fixtures/extensions_stream.ndjson) + [`extensions_stream.expected.json`](fixtures/extensions_stream.expected.json)
   - [`grouped_config_options.ndjson`](fixtures/grouped_config_options.ndjson) + [`grouped_config_options.expected.json`](fixtures/grouped_config_options.expected.json) — ACP `SessionConfigSelectGroup` grouped, flat, mixed, and `null` `configOptions` conformance fixture
   - [`hub_protocol_v1_golden.json`](fixtures/hub_protocol_v1_golden.json) — schema-validated Hub Protocol v1 request/event fixtures consumed by `polyglot-acpd`, `polyglot-server`, `polyglot-client`, and `polyglot-web` contract tests
   - [`knowledge_v1_golden.json`](fixtures/knowledge_v1_golden.json) — schema-validated ADR 0016 Knowledge & Taxonomy C2C relay and domain fixtures shared across Rust, Go, Dart, and TypeScript contract tests

## Cross-Repo Normative Invariants (All 4 Repos)

### 1. Turn, Tool & Background Work Settlement Contract (ADR-0002)
- **Engine (`polyglot-acpd`):**
  - Tool calls are classified into **Foreground Blocking** tools vs. **Background / Detached / Scheduled** work (via ACP v2 `state_update.background`, `_meta.asyncTasks`, `rawInput` hints such as `IsDaemon` / `run_in_background` / `DurationSeconds` / `CronExpression`, and manifest `background_tool_names`).
  - While `session/prompt` is active, background/daemon OS processes and scheduled timers/monitors are never interrupted by settlement logic and MUST NOT block foreground turn completion or Tier-2 tool-boundary steering.
  - Once a turn terminates (`end_turn`, `cancelled`, turn error, or unexpected `PeerEvent::Closed`), the engine MUST settle every open streaming `thought` / `assistant_message` (`entry_finalize`) and every lingering `pending` / `in_progress` **Foreground** `tool_call` (`tool_call_patch`: `completed` on normal `end_turn`, `failed` on `cancelled` / error / disconnect) before emitting the terminal `status_update`. Detached background tasks continue tracking in `backgroundTasks` across turns (only failing on unexpected agent disconnect).
  - Late `tool_call_update` notifications arriving in subsequent turns MUST still patch the existing entry by `toolCallId`.
  - Raw ACP parsers normalize provider status aliases (`running`/`active`/`executing` → `in_progress`; `done`/`success`/`finished` → `completed`; `error`/`cancelled`/`aborted`/`denied`/`rejected` → `failed`) and infer terminal status from `_meta.terminal_exit.exit_code` when `status` is omitted.
- **Consumers (`polyglot-client`, `polyglot-web`):**
  - Consumers MUST treat `status: "idle"` or `status: "error"` on `session.snapshot`, `status_update`, and `node.inventory` as authoritative foreground settlement barriers while preserving detached `backgroundTasks`.

### 2. Busy-Turn Dispatch, Steering & Strict FIFO Queue Contract (ADR-0002)
- Clients (`polyglot-client`, `polyglot-web`) MUST keep the prompt composer interactive during `running` turns and expose:
  - **Enqueue** (`prompt.send` with `dispatchMode: "enqueue"`) to append materialized follow-up prompts (preserving `blocks`, `attachments`, and `configOverrides`) into a strict FIFO queue that auto-drains on normal turn completion;
  - **Steer** (`prompt.send` with `dispatchMode: "steer"`) bypassing the FIFO queue: Tier-1 native `_session/steering` (`_meta.steering.idleBehavior: "promptRequired"`) when advertised and config-compatible, or Tier-2 tool-boundary graceful interrupt buffered in `steerBuffer` (`steerPhase`: `idle` | `awaiting_tool_boundary` | `cancelling`) with manual hard-interrupt escalation (`forceInterrupt: true` or repeat steer);
  - **Cancel** (`prompt.cancel`) as an independent hard stop that cancels pending approvals, clears `steerBuffer`, pauses `queuedPrompts`, and sends `session/cancel`;
  - **FIFO Queue Control** (`prompt.queue.control`: `pause`, `resume`, `remove`, `clear`, `update`) synchronized via `session.snapshot.queuedPrompts` and `queue_replace` deltas.

