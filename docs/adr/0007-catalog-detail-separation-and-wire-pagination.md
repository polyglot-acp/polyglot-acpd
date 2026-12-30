# ADR 0007: Catalog/Detail Wire Separation, Unified 256 KiB Pagination, and On-Demand Entry Details

- **Status:** Draft (Phase 1 — Consumer Audit, Wire Specification & Rollout Plan)
- **Date:** 2026-12-30
- **Repositories:** `polyglot-acpd` (SoT & headless daemon), `polyglot-server` (Hub/Relay), `polyglot-client` (`polyglot_core`, `polyglot_ui_kit`, Desktop Host & Client), `polyglot-mobile` (PDA Host & Client), `polyglot-web` (Web/PWA Client)
- **Verified Baseline (`origin/main`):**
  - `polyglot-acpd`: `4b61f60`
  - `polyglot-client`: `4e968f7`
  - `polyglot-server`: `948ab10`
  - `polyglot-mobile`: `9323e71`
  - `polyglot-web`: `8382018`
- **Schema Draft:** [`spec/drafts/catalog-detail-protocol.schema.json`](../../spec/drafts/catalog-detail-protocol.schema.json)
- **Related:** [ADR 0001](./0001-node-file-transfer-protocol.md), [ADR 0002](./0002-semantic-events-steering-and-fifo-queue.md), [ADR 0003](./0003-layered-runtime-architecture-and-turn-snapshots.md), [ADR 0005](./0005-unified-polyglot-mcp-protocol.md)

---

## 1. Context & Verified Root Cause

On 2026-12-30, six Hub WebSocket disconnects were observed during active remote sessions (three on mobile, three on desktop). All three desktop disconnects coincided with uploading large `session.snapshot` frames (~8 MiB each; 12 frames sent after 17:00 local time).

Codebase inspection across all five repositories confirms the exact failure chain:

1. **Single-socket heartbeat starvation:** `polyglot-server` enforces a `25s` RFC 6455 Ping interval with a `10s` Pong timeout and `10s` write timeout (`internal/hub/conn.go:25-27, 373-405`). When a Node serializes an ~8 MiB `session.snapshot` onto the same WebSocket TCP connection, Pong frames queue behind the multi-megabyte data frame and exceed the 10-second liveness deadline on constrained links.
2. **Pack-to-8-MiB Desktop budget & bypass in `_capWireEntry`:** Desktop `RelayHostHandler` sets `maxSnapshotPayloadBytes = 8 MiB` (`polyglot-client/app/lib/services/relay/relay_host_handler.dart:70-79`) and packs entries until the 8 MiB budget fills (`relay_host_serialization.dart:42-97`). `_capWireEntry` (`relay_host_serialization.dart:193-237`) only truncates top-level `String` fields (`output`, `stdout`, `stderr`, `rawOutput` when `String`) and caps `rawInput` to 4 KiB; `List`-typed `content[]` blocks (including base64 `ContentBlock::Image` and full `diff` payloads) and `Map`/`List`-typed `rawOutput` bypass field truncation completely. A single image-generation `tool_call` can embed the same multi-megabyte base64 image in both `content[]` and `rawOutput`.
3. **Zero byte budget on Mobile-as-host:** `PdaRelayHostBridge._applySnapshotWireBudget` (`polyglot-mobile/lib/state/pda_relay_host_bridge.dart:701-740`) only limits entry count (`defaultSnapshotTailLimit = 80`, max `200`) and truncates top-level `String` fields (`text`, `stdout`, `stderr`, `output`, `content` when `String`); it enforces **no byte budget** and does not cap `rawInput`, `rawOutput`, `List`-typed `content[]`, `diffs`, or `landedTrace`.
4. **Additional unbounded wire leaks uncovered during audit:**
   - `AssistantMessageEntry.landedTrace` clones full `ThoughtEntry` and `ToolCallEntry` structs verbatim (including unbounded `rawOutput` and `content[]`) directly inside mainline assistant messages (`acpd-core/src/state/branch_landing.rs:258-291`).
   - `LocalShellEntry.stdout` and `stderr` are inlined on snapshots and streamed over `session.delta` (`text_append`).
   - `SessionSnapshot.consolidatedDiffs` (schema optional field) carries full `oldText`/`newText` across the session.
   - `QueuedPromptItem.attachments[].bytesBase64` permits inline base64 attachments inside `session.snapshot` / `queue_replace`.
   - `acpd-core`'s `DeltaRingBuffer` byte estimator (`crates/acpd-core/src/sync.rs:85, 141`) estimates `ToolCall.content` as `content.len() * 128`, severely underestimating embedded base64 images and large diffs.

---

## 2. Core Architectural Decision & Hard Boundaries

### 2.1 Type-Driven Catalog vs. Detail Separation

Separate transcript wire payloads strictly **by field type**, never by byte-size heuristic thresholds and never by ad-hoc tool-name or field-name blacklists/whitelists:

1. **Catalog (`session.snapshot`, `session.delta`, `session.entries.page`):**
   - Carries user and assistant prose text, tool call summary metadata (title, kind, status, duration, changed files with added/removed line counts, and strongly-typed detail part descriptors with kind and byte size), thought/shell timing & detail descriptors, and control-plane session state (`header`, `plan`, `usage`, `backgroundTasks`, `sideBranches`, `queuedPrompts` without binary blobs, `pendingApprovals`).
   - All catalog fields are **strongly typed and required** (no untyped `rawInput`, `rawOutput`, `content[]`, `diffs`, `thought.text`, `local_shell.stdout/stderr`, or `consolidatedDiffs` on catalog wire frames).
2. **Detail (on-demand per entry, paginated):**
   - Tool input (`tool_input`), tool output (`tool_output`), file diffs (`diff`), terminal output (`terminal`), reasoning/thought prose (`thought`), local shell streams (`shell_stdout`, `shell_stderr`), and image descriptors (`image`).
   - Fetched **only** when a user explicitly opens an entry (`session.entry.detail.get`), paginated under the exact same 256 KiB budget.
   - Binary image bytes travel **exclusively over the existing HTTP byte channel** (`GET /v1/nodes/{nodeId}/files/raw` backed by `node.file.stream.pull` -> `PUT /v1/nodes/{nodeId}/file-streams/{streamId}`), never inside WebSocket JSON.
3. **Unified 256 KiB Envelope-Inclusive Wire Budget:**
   - Every catalog page (`session.snapshot`, `session.entries.page.result`, `session.delta`) and every detail page (`session.entry.detail.result`, `session.entry.detail.delta`) MUST fit within **`256 KiB` (`262,144` UTF-8 bytes), including the full outer `HubEnvelope`**.
   - Oversized single prose entries (`user_prompt.text`, `assistant_message.text`, etc.) are sliced cleanly across consecutive pages on UTF-8 scalar boundaries with **zero content loss**.
   - Shared Dart budgeting/pagination library lives in `polyglot-client/packages/polyglot_core` (consumed by both Desktop `RelayHostHandler` and Mobile `PdaRelayHostBridge`), with an algorithmically identical Rust counterpart in `polyglot-acpd/crates/acpd-core` (for headless `acpd-daemon`), cross-verified by shared golden conformance fixtures.
4. **Zero Automatic Detail Fetching:**
   - Unopened entries MUST issue **0** detail requests and **0** file/image requests.
   - Scrolling, reconnecting, or re-subscribing to a session MUST NOT automatically pull entry details or re-subscribe to detail streams.
   - Previously fetched details and images are served from local client cache (revalidated via `detailRevision` / `ETag` only on explicit user open/refresh).
5. **Running Tool Live Detail Streaming:**
   - While a tool (or thought / local shell) is running, `session.delta` updates **catalog status and detail byte sizes/revision only**.
   - Only when a user explicitly opens that running entry does the client subscribe (`session.entry.detail.subscribe`) to receive live `session.entry.detail.delta` chunks (`<= 256 KiB`). Collapsing the entry, leaving the session, or disconnecting immediately stops the stream (`session.entry.detail.unsubscribe` + Hub ref-count cleanup).
6. **Exception — Pending Approvals:**
   - Any approval awaiting user decision (`approval.requested` and `session.snapshot.pendingApprovals`: `permission`, `question`, `cross_session_dispatch`) MUST carry its complete decision payload so the user never approves blindly from a title alone.

### 2.2 Explicit In-Process Persistence vs. Network Relay Wire Boundary

`polyglot-acpd` (`acpd-core`) is stateless-disk: Desktop (`polyglot-client/app`) persists full entries into local SQLite (`transcript_entries.payload_json`) and Mobile (`polyglot-mobile`) persists full entries into `<sessionId>.json` (`LocalSessionStore`) by consuming events from embedded `acpd-ffi`.

Therefore:
- **In-process FFI host boundary (`acpd-ffi` <-> embedding host persistence):** Continues to deliver complete internal engine events to the embedding host so local SQLite / `LocalSessionStore` keeps full `rawInput`, `rawOutput`, `content`, `thought.text`, and `stdout`/`stderr` without changing any database schema or losing offline history.
- **Network Relay Wire boundary (Node <-> Hub <-> Client):** Enforced at `RelayHostHandler` (Desktop), `PdaRelayHostBridge` (Mobile), and `acpd-daemon` WebSocket transport (Cloud/Headless Node). All frames crossing the Hub WebSocket strictly obey the Catalog/Detail contract.

### 2.3 Explicit Non-Goals

- **No database schema changes** (Desktop SQLite `transcript_entries`, Mobile `LocalSessionRecord` v2 JSON, Server SQLite remain untouched).
- **No historical data migration** (existing stored entries are projected to Catalog and served as Detail / HTTP assets on the fly).
- **No WebSocket heartbeat parameter changes** (`25s` Ping / `10s` Pong / `10s` write timeout stay untouched).
- **No legacy wire compatibility** (missing required catalog fields or forbidden legacy detail fields on catalog wire frames are rejected immediately with `invalid_payload`).

### 2.4 Circle & Edge Invariants

- **Edge invariant (sender limit <= receiver limit, full encoded unit):**
  - Catalog & Detail WS frames: sender enforces `encodedEnvelopeUtf8Bytes <= 262,144` (`256 KiB`) strictly below Hub inbound `16 MiB` (`internal/hub/conn.go:29`) and outbound `12 MiB` (`internal/hub/conn.go:30`, `polyglot_core` `defaultMaxOutboundFrameBytes`, `acpd-daemon/src/server.rs:30`).
  - HTTP image/asset streams: sender enforces `<= 64 MiB` (`MaxFileStreamBytes`, `polyglot-server/internal/hub/file_stream.go:31`; Mobile's current `8 MiB` host cap should be aligned — see Section 6.3).
- **Circle invariants (every automatic cycle spends a finite budget; only user action or confirmed business success refills):**
  - `session.entry.detail.get` and `session.entry.detail.subscribe` have **no automatic trigger** — initiated solely by explicit user expand/scroll-detail actions.
  - Deterministic errors (`invalid_payload`, `entry_not_found`, `detail_not_available`, `invalid_cursor`, `asset_not_found`, `asset_too_large`, `payload_too_large`) carry `retryable: false` and MUST NOT be auto-retried.
  - `detail_revision_changed` (when a running tool mutates mid-pagination) allows at most **1** automatic restart from `cursor: null` per user-initiated fetch; a second consecutive mismatch stops and shows a manual "Refresh" action.
  - On WS reconnect, existing `AutoResubscribeBudget` (budget `1`, `polyglot_core` / `polyglot-web`) governs `session.subscribe` only; `detailSubs` are **cleared on disconnect** and never auto-resubscribed.

---

## 3. Five-Repository Consumer Inventory

Every consumer across `polyglot-acpd`, `polyglot-client`, `polyglot-mobile`, `polyglot-web`, and `polyglot-server` that currently reads `rawInput`, `rawOutput`, `ToolCall.content`, `ThoughtEntry.text`, `LocalShellEntry.stdout/stderr`, `landedTrace`, or `consolidatedDiffs` is cataloged below.

### 3.1 Summary Matrix

| # | Feature / Consumer | Repos & Key Locations (`origin/main`) | Fields Currently Read | Destination | Notes & Action |
|---|---|---|---|---|---|
| 1 | **Session Portals** (tool-call portals & branch MCP portals) | `client`: `packages/polyglot_ui_kit/.../polyglot_tool_presenter.dart:80-473`, `app/.../tool_call_row.dart:88-98`<br>`mobile`: `lib/ui/widgets/polyglot_session_portal.dart:229-257`, `lib/state/tool_call_normalizer.dart:168-223`<br>`web`: `src/core/c2c/branchHelpers.ts:284-369`<br>`acpd`/`client`/`mobile`/`web`: `ChildCompletionEntry` | `rawInput`, `rawOutput`, `outputText` (for `polyglot_{create,send_to,read,read_session_diffs,branch_fanout,branch_peek,branch_return}`); `ChildCompletionEntry` already structured | **Catalog** (strongly-typed `portal` metadata on `ToolCallCatalogEntry`) | Must remain clickable without expanding tool details (Rule 4). Producer projects `SessionPortalMeta` from first-party `acpd-core::mcp` contract (see §6.2 for design tension). `ChildCompletionEntry` unchanged. |
| 2 | **Question Cards** (live pending vs. historical) | `acpd`: `runtime/approval.rs:340-416`, `providers/grok/mod.rs:56-190`<br>`client`: `packages/polyglot_core/.../user_question.dart:117-220`, `app/.../question_prompt_card.dart`<br>`mobile`: `lib/ui/widgets/approval_question_body.dart:20-745`<br>`web`: `src/core/ui/RemoteTranscriptView.tsx:97-180` | `ApprovalRequestedEvent.question` (live); `user_question.dart:154-220` reads `rawInput['questions']` for `ask_question` tool; `extractFromGenUiText` reads `assistant_message.text`. No repo renders historical answered-question cards from `ToolCallEntry`. | **Approval Exception (Full)** for live pending questions; **On-Demand Detail** for historical `ask_question` tool rows | Live questions stay full inside `approval.requested` / `pendingApprovals` (Rule 6). Unify `acpd`'s `ElicitationRequest` JSON with `PendingQuestionPayload` schema. |
| 3 | **Knowledge Base Cards** (`polyglot_kb_*` & KB UI) | `acpd`: `mcp/extensions.rs:405-746` (schemas only)<br>`client`: `app/lib/knowledge/knowledge_mcp_handler.dart`, `ui/knowledge/*`<br>`mobile`: `lib/knowledge/*`, `lib/ui/chat_screen_knowledge.dart:386`, `room_action_whitelist.dart:74-78`<br>`web`: `src/ext/knowledge/*` | KB cards sync exclusively via `knowledge.*` RPCs (`knowledge-v1.schema.json`). Message peel reads `user_prompt.text` / `assistant_message.text`. No repo renders custom in-transcript KB cards from `rawInput`/`rawOutput`. | **On-Demand Detail** for `polyglot_kb_*` tool payloads; **Catalog** already covers prose & `toolName` | Preserving canonical `toolName` on `ToolCallCatalogEntry` lets Mobile `RoomActionWhitelist` keep suppressing `polyglot_kb_*` housekeeping rows without `rawInput`. |
| 4 | **Plan** (`PlanEntry` / `update_plan`) | `acpd`: `state/acp_updates.rs:536-542`<br>`client`: `app/lib/ui/features/plan/plan_tab.dart`, `infra/polyglot_plan_mcp_server.dart`<br>`mobile`: `pda_session_mirror_reducer.dart:134,623`, `pda_mcp_server.dart:480-716` (no UI widget)<br>`web`: `src/core/ui/ContextPanel.tsx:302-314` | Dedicated `session.snapshot.plan` & `plan_replace` delta (`PlanEntry[]`). Zero repos scrape `update_plan` or `TodoWrite` tool calls for plan state. | **Catalog** (`session.snapshot.plan` + `plan_replace`); **On-Demand Detail** for `update_plan` tool I/O | Already cleanly decoupled from `ToolCallEntry`. |
| 5 | **Background Tasks Panel** | `acpd`: `state/semantic.rs:108-193,967-994` (classifies locally from `raw_input`)<br>`client`: `prompt_queue_tray.dart:341`<br>`web`: `Composer.tsx:2244-2260`<br>`mobile`: `lib/ui/widgets/sky_fleet_drawer.dart:202-220,566-575` | `acpd` inspects `raw_input` **in-process** before emitting `BackgroundTaskRecord[]` (`detail <= 80 chars`). Desktop & Web read `backgroundTasks` only. **Mobile `SkyFleetDrawerOverlay`** scans `parentEntries` / child mirror for `(entry.output ?? entry.text)`! | **Catalog** (`backgroundTasks[]` + `BackgroundTaskRecord.detail` + `assistant_message.text`); **On-Demand Detail** for full running tool output | Update Mobile `SkyFleetDrawerOverlay._resolveInlineToolSnippet` to show `BackgroundTaskRecord.detail` / `ToolCallCatalogEntry.title` + `status` instead of scraping `entry.output` (live output only if user opens that tool). |
| 6 | **Usage Stats** | `acpd`: `state/telemetry.rs`, `state/acp_updates.rs:136-163,620-715`<br>`client`: `usage_widgets.dart`, `telemetry_status_bar.dart`, `turn_stats_footer.dart`<br>`mobile`: `local_session_record.dart`, `pda_session_mirror_reducer.dart:176,505` (compaction flag only)<br>`web`: `ContextPanel.tsx:474-507`, `TranscriptEntryList.tsx:841-842` | `SessionSnapshot.usage` (`SessionUsage`), `usage_update` delta, `AssistantMessageEntry.turnUsage` & `turnDurationMs`. Zero transcript scanning of tool/thought payloads. | **Catalog** (stays in `session.snapshot.usage`, `usage_update`, `AssistantMessageCatalogEntry`) | Zero detail fetches needed. |
| 7a | **Cross-Node `polyglot_read_session` & Search (`session.search` / `polyglot_search_sessions`)** | `acpd`: `runtime/session.rs:1264-1333` (`session.search` in-memory)<br>`client`: `local_api_service.dart:662-889`, `polyglot_db.dart:1374-1565` (FTS5 + `payload_json`)<br>`mobile`: `pda_mcp_session_handlers.dart:303-655,826-936`, `pda_mcp_app_dispatch.dart:573-647` (`_readRemoteSessionFallback`)<br>`server`: `rpc_routing.go:367-380,627-675` (pure relay) | Host-local RPCs execute on the **owning host** against full local DB/`LocalSessionRecord`/`acpd` RAM. **Exception 1:** Mobile local `polyglot_read_session` currently prefers `mirror.entries` when lengths match (`:332-343`) and drops `content`/`diffs` (`:826-842`). **Exception 2:** Mobile `_readRemoteSessionFallback` (for headless `acpd`) falls back to remote `session.entries.page`. | **Host-Local Store** on owning node; **On-Demand Detail** only for `_readRemoteSessionFallback` when caller explicitly passes `includeToolOutput`/`includeThoughts`/`includeDiffs: true` | Fix Mobile local `polyglot_read_session` to always read authoritative `LocalSessionRecord` (not catalog mirror). Default `polyglot_read_session` (`includeToolOutput=false, includeThoughts=false`) already works from Catalog. |
| 7b | **In-Thread `Ctrl+F` Search** | `client`: `app/lib/ui/features/transcript/transcript_search_bar.dart:25-71` | Searches `user_prompt.text`, `assistant_message.text`, `thought.text`, `tool_call.title` + `locations.path`, `local_shell.{command,stdout,stderr}`, `compaction`, `child_completion`. | **Catalog** (+ locally cached details) for instant client search; owning-node `session.search` RPC for full remote deep search | Must NOT trigger background detail fetches on `Ctrl+F`. |
| 8 | **Voice** | `mobile`: `lib/state/pda_controller_voice.dart:119-149,192-285`, `transcript_entry_card.dart:298-407` (absent in `acpd`/`client`/`web`) | Reads **only `entry.text`** of last 6 `user_prompt`/`assistant_message` entries + `header.workspacePath` for STT term biasing, plus `attachments` (`kind: "audio"`). Zero reads of tool calls or thoughts. | **Catalog** (already 100% satisfied) | Zero detail fetches needed. |
| 9a | **Context Handoff / Resume / Provider Switch / Compaction** | `acpd`: `runtime/session.rs:1678-1858`, `runtime/connection.rs:116-195`, `runtime/prompt.rs:3728-4246`<br>`client`: `transcript_models.dart:2370-2500`<br>`mobile`: `local_session_record.dart:222-274` | All execute **on the owning host** against local RAM / SQLite / `LocalSessionRecord`. (`acpd` handoff reads prose, `shared_with_agent` shell, `ChildCompletion`, and up to 12 touched paths; ignores `rawInput`/`rawOutput`/`thought`.) | **Host-Local Store** (unaffected by relay catalog) | Preserved by the in-process FFI boundary (§2.2). |
| 9b | **Side-Branch `landedTrace` & `session.branch.peek`** | `acpd`: `state/branch_landing.rs:258-291`, `state/branch_lifecycle.rs:902-1010`<br>`client`: `assistant_message_card.dart:213`, `merged_branch_group_card.dart:211`<br>`web`: `TranscriptEntryList.tsx:324-334` | `landedTrace` currently embeds full cloned `ThoughtEntry` & `ToolCallEntry` (with base64 images & `rawOutput`). `session.branch.peek` returns full `TranscriptEntry[]` in `mainlineDelta`/`peerEntries`. | **Catalog** (catalog-form entries inside `landedTrace` & `branch.peek`); **On-Demand Detail** via `(entryId, traceEntryId)` | Critical leak plugged: `landedTrace` items MUST use `ThoughtCatalogEntry` / `ToolCallCatalogEntry`. |
| 10 | **Local Shell (`!cmd`)** | `client`: `local_shell_card.dart`, `transcript_models.dart:335-427`<br>`mobile`: `transcript_entry_card_blocks.dart:19-121`<br>`web`: `TranscriptTracePrimitives.tsx:941-986`, `App.tsx:970-978` | `command`, `workingDirectory`, `exitCode`, `isRunning`, `durationMs`, `stdout`, `stderr`. | **Catalog** (`command`, `workingDirectory`, `exitCode`, `isRunning`, `durationMs`, `details` sizes); **On-Demand Detail** (`shell_stdout`, `shell_stderr` + live subscribe while running) | Prevents multi-MB `!cmd` output from bloating snapshots or deltas. |
| 11 | **Diffs & Touched Files (`ReviewTab`, `ChangesTab`, `@` completion)** | `client`: `transcript_models.dart:2722-2960`, `context_panel.dart:254-281`, `review_tab.dart`, `changes_tab.dart`, `tool_call_row.dart:649-676`<br>`mobile`: `transcript_entry_card.dart:832-956`, `room_action_whitelist.dart:419-471`, `pda_controller_sessions.dart:582`<br>`web`: `TranscriptTracePrimitives.tsx:271-323`, `useC2CRemote.ts:1750-1780` | `ToolCall.content[].diff` (`oldText`/`newText`), `ToolCall.locations`, `rawInput` prior content for deleted files, `SessionSnapshot.consolidatedDiffs`. | **Catalog**: per-tool `changedFiles: [{ path, addedLines, removedLines, isDeleted }]` + lightweight `touchedFiles` (no diff text).<br>**On-Demand Detail**: `diff` (`oldText`/`newText`) via `session.entry.detail.get` (and `session.diffs.read` routed in `polyglot-server` for ReviewTab). | Remove `consolidatedDiffs` from `SessionSnapshot`. `@` file completion, ChangesTab, badges, and Room Mode file counts all work from `changedFiles` with 0 detail fetches. |
| 12 | **Thought Cards, Auto-Expand & TurnGraph** | `client`: `thought_row.dart:180`, `turn_graph_layout.dart:174,276`, `quick_prompt_coordinator.dart:615`<br>`mobile`: `transcript_entry_card.dart:608-709` (auto-expands streaming thought in Studio!)<br>`web`: `TranscriptTracePrimitives.tsx:340-419`, `turnGraphLayout.ts:97-98` | `ThoughtEntry.text`. | **Catalog**: `startedAt`, `completedAt`, `durationMs`, `details` (`thought` byte size).<br>**On-Demand Detail**: `thought` text via `detail.get` / `detail.subscribe` only when tapped open. | Mobile Studio MUST NOT auto-expand / auto-fetch streaming thoughts unless user opens them (Rule 4). TurnGraph shows `Thought · <duration>` instead of `text.slice(0, 96)`. |
| 13 | **Tool-Call Expanded Details & Sub-Presenters** | `client`: `tool_call_row.dart` (`_SearchCallDetails`, `_ScheduleCallDetails`, `_BranchToolCallDetails`, fallback JSON)<br>`mobile`: `room_action_whitelist.dart` (`pu_*`, `polyglot_set_*`), `transcript_entry_card.dart`<br>`web`: `TranscriptTracePrimitives.tsx:516-728` | `rawInput`, `rawOutput`, `content[]`, `commandPreview`. | **Catalog**: `title`, `kind`, `status`, `durationMs`, `changedFiles`, `details`, `detailRevision`, `toolName`, `portal`.<br>**On-Demand Detail**: `tool_input`, `tool_output`, `terminal`, `diff`, `image`. | All expanded sub-presenters move cleanly to on-demand detail. Collapsed rows use catalog fields only (see §6.2 on `pu_*` / `polyglot_set_*` Room labels). |
| 14 | **Images (Tool-Generated vs. User/Markdown)** | `acpd`: `ContentBlock::Image` stored in RAM `content[]`<br>`client`: `relay_file_stream_uploader.dart`, `hub_relay_service.dart:891-965`<br>`mobile`: `pda_remote_media_cache.dart`, `remote_media_image.dart` (already HTTP!)<br>`web`: `useC2CRemote.ts:2207-2265` (still WS `node.file.read` base64!) | Base64 inside `ToolCall.content[]` & `rawOutput`; file paths in `PromptAttachmentSummary` & Markdown `![alt](path)`. | **Catalog**: `details` carries `{ kind: "image", byteSize, count }` (zero base64).<br>**Detail + HTTP**: `detail.get` returns `ImageAssetRef` -> client fetches raw bytes over `GET /v1/nodes/{nodeId}/files/raw` (`entry_asset` source). | Zero WS JSON base64. Web migrates remote image loading from `node.file.read` to HTTP `GET /v1/nodes/{nodeId}/files/raw` -> `Blob` URL. |
| 15 | **Markdown Export & Copy** | `client`: `transcript_exporter.dart:63-350`<br>`mobile`: `chat_session_actions_sheet.dart:16-117`<br>`web`: `App.tsx:951-1000` | `user_prompt.text`, `assistant_message.text`, `child_completion`; optionally `tool_call` output/diffs, `thought.text`, `local_shell.stdout/stderr`. | **Catalog** by default on remote clients (or explicit user-triggered detail pull if user selects "Include full tool outputs/thoughts"). | Local host exports read local store directly; remote exports never silently bulk-fetch all details unless user explicitly requests full export. |
| 16 | **Cloud Chat Archival (`polyglot-server/ext/chat`)** | `server`: `internal/hub/bound_worker.go:239-346`, `ext/chat/persistence.go:19-64` | Calls `Hub.FetchSessionSnapshot` before stopping a bound cloud worker and saves `entries` to `cloud_entries` SQLite. | **Needs explicit handling** (see §6.9) | If `acpd-daemon` emits catalog-only snapshots, `ext/chat` archival loses detail payloads unless it fetches details or requests an internal archive dump before worker teardown. |

---

## 4. Wire Protocol Draft

The normative Draft 2020-12 JSON Schema for all new and updated payloads is provided in [`spec/drafts/catalog-detail-protocol.schema.json`](../../spec/drafts/catalog-detail-protocol.schema.json).

### 4.1 Catalog Entry Model (`CatalogEntry`)

Every catalog entry requires:
- `type`: closed discriminator (`user_prompt | assistant_message | tool_call | thought | local_shell | provider_handoff | compaction | child_completion`)
- `id`: unique entry ID (`string`, minLength 1)
- `seq`: deterministic 0-based monotonic entry index in the session (`integer >= 0`)
- `timestamp`: UTC RFC 3339 timestamp

#### Key Per-Type Catalog Contracts (`additionalProperties: false`)

1. **`ToolCallCatalogEntry` (`type: "tool_call"`)** — strictly forbids `rawInput`, `rawOutput`, `content`, `diffs`, `locations`:
   - Required: `type`, `id`, `seq`, `timestamp`, `toolCallId`, `title`, `kind` (`ToolCallKind` enum), `status` (`ToolCallStatus`), `durationMs` (`integer | null`), `changedFiles` (`ToolFileChangeSummary[]`, required, `[]` when none), `details` (`DetailPartSummary[]`, required, `[]` when none), `detailRevision` (`integer >= 0`).
   - Optional typed metadata: `agentId`, `toolName` (`string | null`), `portal` (`SessionPortalMeta | null`), `branchId`, `detached`, `detachedAtEpoch`.
   - `ToolFileChangeSummary`: required `{ path: string, addedLines: integer, removedLines: integer, isDeleted: boolean }`.
   - `DetailPartSummary`: required `{ kind: DetailKind, byteSize: integer, count: integer }`, where `DetailKind` is `tool_input | tool_output | diff | terminal | thought | shell_stdout | shell_stderr | image`.
   - `SessionPortalMeta`: strongly-typed first-party navigation payload `{ action, targetSessionId, targetNodeId, targetNodeName, targetTitle, branchId, branches, outcome }` (optional, `null` for non-portal tools).

2. **`ThoughtCatalogEntry` (`type: "thought"`)** — strictly forbids `text`:
   - Required: `type`, `id`, `seq`, `timestamp`, `startedAt`, `completedAt` (`date-time | null`), `durationMs` (`integer | null`), `details` (`DetailPartSummary[]`, containing `{ kind: "thought", byteSize, count: 1 }` when non-empty), `detailRevision` (`integer >= 0`).

3. **`LocalShellCatalogEntry` (`type: "local_shell"`)** — strictly forbids `stdout`, `stderr`:
   - Required: `type`, `id`, `seq`, `timestamp`, `command`, `workingDirectory`, `exitCode` (`integer | null`), `isRunning` (`boolean`), `durationMs` (`integer | null`), `sharedWithAgent` (`boolean`), `contextDelivered` (`boolean`), `details` (`DetailPartSummary[]` for `shell_stdout` / `shell_stderr`), `detailRevision` (`integer >= 0`).

4. **`UserPromptCatalogEntry` (`type: "user_prompt"`) & `AssistantMessageCatalogEntry` (`type: "assistant_message"`)**:
   - Required: `text` (`string`) and `textSlice` (`TextByteSlice`: `{ offsetBytes, lengthBytes, totalBytes, isComplete }`).
   - `AssistantMessageCatalogEntry.landedTrace`: `Array<ThoughtCatalogEntry | ToolCallCatalogEntry>` (catalog-form ONLY; each item's detail is fetched via `(entryId, traceEntryId)`).
   - `UserPromptCatalogEntry.attachments`: `PromptAttachmentSummary[]` (never carries `bytesBase64`).

5. **`ProviderHandoffCatalogEntry`, `CompactionCatalogEntry`, `ChildCompletionCatalogEntry`**:
   - Carry required `seq`; `CompactionCatalogEntry` (`summary`) and `ChildCompletionCatalogEntry` (`summary`) include `summarySlice: TextByteSlice | null` so even abnormally large summaries obey the 256 KiB rule without truncation.

### 4.2 Unified 256 KiB Envelope-Inclusive Pagination (`polyglot_core` & `acpd-core`)

Constant: `MAX_WIRE_PAGE_BYTES = 262_144` (`256 KiB`), measured as the exact `UTF-8` byte length of the serialized outer `HubEnvelope` JSON (with `MarshalEnvelopeNoEscapeHTML` / non-HTML-escaped JSON).

#### Reverse Catalog Pagination (`session.snapshot` & `session.entries.page`)

- **Cursor (`CatalogPageCursor`):**
  ```json
  { "entrySeq": 42, "textEndByte": 180000 }
  ```
  - `entrySeq`: `integer >= 0` — the next entry index to pack (inclusive when `textEndByte != null`, exclusive upper bound when `textEndByte == null`).
  - `textEndByte`: `integer >= 0 | null` — exclusive UTF-8 byte end offset inside `entrySeq`'s prose `text` when a single entry spans multiple pages (`null` means pack complete entry `entrySeq - 1` and older).
- **Packing Algorithm (newest-to-oldest):**
  1. Serialize the outer envelope shell (metadata + empty `entries: []` + worst-case cursor placeholder) and compute exact `baseBytes`.
  2. Iterate backward from the starting `(entrySeq, textEndByte)`:
     - Measure exact serialized UTF-8 bytes of appending candidate catalog entry `E`.
     - If `currentBytes + entryBytes <= MAX_WIRE_PAGE_BYTES`: prepend `E` to page and advance to `entrySeq - 1`.
     - Else if `entries` is **non-empty**: stop packing this page; emit `hasMoreBefore = true`, `nextBeforeCursor = { entrySeq: E.seq + 1, textEndByte: null }` so `E` starts fresh in the next page without needless fragmentation.
     - Else (`entries` is **empty**, meaning single entry `E` alone exceeds remaining page budget):
       - For text-bearing entries (`user_prompt`, `assistant_message`, `compaction`, `child_completion`): compute available text bytes `budget = MAX_WIRE_PAGE_BYTES - shellWithEmptyTextBytes`, binary-search/scan backward from `endByte` to the largest UTF-8 scalar boundary (`char` boundary) whose JSON-escaped UTF-8 length fits `<= budget`. Emit slice `[startByte..endByte)` with `textSlice = { offsetBytes: startByte, lengthBytes: endByte - startByte, totalBytes, isComplete: false }`.
       - If `startByte > 0`, set `nextBeforeCursor = { entrySeq: E.seq, textEndByte: startByte }`, `hasMoreBefore = true`.
       - If `startByte == 0`, set `nextBeforeCursor = (E.seq > 0) ? { entrySeq: E.seq, textEndByte: null } : null`, `hasMoreBefore = E.seq > 0`.
       - *(Edge guard for `SessionSnapshot` metadata overflow: if non-entry `SessionSnapshot` metadata leaves less than `MIN_ENTRY_BUDGET_BYTES = 16 KiB`, `session.snapshot` emits `entries: []`, `hasMoreBefore = totalEntryCount > 0`, `nextBeforeCursor = { entrySeq: totalEntryCount, textEndByte: null }`, and the client pulls the first catalog page via `session.entries.page`. See §6.5.)*
- **Client Reassembly Invariant:**
  - Clients key entries by `entry.id` and maintain a sorted map of `(offsetBytes -> textChunk)` for any entry with `textSlice.isComplete == false` (never naively deduplicating by `entry.id` alone!).
  - When contiguous chunks cover `[0..totalBytes)`, the entry is marked complete with zero lost or duplicated bytes.

#### Request & Response (`session.entries.page` -> `session.entries.page.result`)

- **Request (`SessionEntriesPageRequest`):**
  - Required: `nodeId`, `sessionId`
  - Optional: `beforeCursor: CatalogPageCursor | null` (`null` = newest page), `maxEntries: integer (1..200, default 80)` — note byte budget `256 KiB` is always the hard ceiling; `maxEntries` only caps count.
- **Response (`SessionEntriesPageResult`):**
  - Required: `sessionId`, `entries: CatalogEntry[]` (ordered oldest-to-newest within the page), `totalEntryCount`, `hasMoreBefore`, `nextBeforeCursor: CatalogPageCursor | null`.
  - Note: Promote reply type to explicit `session.entries.page.result` (replacing ad-hoc `ack` overloading in Desktop/Mobile) so schema validation covers both request and response symmetrically.

### 4.3 Catalog `session.snapshot` & `session.delta` Changes

- **`SessionSnapshot` changes:**
  - Required pagination fields: `entries: CatalogEntry[]`, `totalEntryCount`, `hasMoreBefore`, `nextBeforeCursor: CatalogPageCursor | null`.
  - **Removed:** `consolidatedDiffs` (replaced by per-tool `changedFiles` + optional lightweight `touchedFiles` without diff text).
  - **Tightened:** `QueuedPromptItem.attachments` on wire MUST use `PromptAttachmentSummary` (no `bytesBase64`).
- **`SessionDelta` (`CatalogDeltaOp`) changes:**
  - `entry_append`: `entry: CatalogEntry`. If a single newly appended prose entry exceeds `256 KiB`, the producer splits it into an initial `entry_append` (first UTF-8-aligned chunk, `textSlice.isComplete: false`) followed by sequential `text_append` deltas, each `<= 256 KiB`.
  - `text_append`: `field` restricted to `"text"` on `user_prompt` / `assistant_message` ONLY (removed `"stdout"` and `"stderr"`).
  - `tool_call_patch`: **catalog fields only** — required `op`, `entryId`, `toolCallId`, `detailRevision`; optional `title`, `kind`, `status`, `durationMs`, `changedFiles`, `details`, `toolName`, `portal`. Strictly **forbids** `rawInput`, `rawOutput`, `content`, `locations`, `terminalOutputDelta`, `terminalMetaId`, `terminalExitCode`.
  - `thought_patch` *(new)*: required `op: "thought_patch"`, `entryId`, `detailRevision`, `details`; optional `completedAt`, `durationMs`. Never carries `text`.
  - `local_shell_patch` *(new)*: required `op: "local_shell_patch"`, `entryId`, `detailRevision`, `details`; optional `exitCode`, `isRunning`, `durationMs`. Never carries `stdout`/`stderr`.
  - `entry_update`: `entry: CatalogEntry`.

### 4.4 On-Demand Entry Detail RPC (`session.entry.detail.get` -> `session.entry.detail.result`)

- **Request (`SessionEntryDetailGetRequest`):**
  ```json
  {
    "nodeId": "node-example-01",
    "sessionId": "sess-example-001",
    "entryId": "ent-tc-001",
    "traceEntryId": null,
    "kinds": null,
    "cursor": null,
    "ifNoneMatchRevision": null
  }
  ```
  - `traceEntryId`: `null` for top-level entries; set to child ID when opening a `ThoughtCatalogEntry` or `ToolCallCatalogEntry` inside `AssistantMessage.landedTrace`.
  - `kinds`: optional `DetailKind[]` filter (`null` = all parts in deterministic order: `tool_input` -> `terminal` -> `diff` -> `tool_output` -> `image` for `tool_call`; `thought` for `thought`; `shell_stdout` -> `shell_stderr` for `local_shell`).
  - `cursor` (`DetailPageCursor | null`): `{ "partIndex": integer >= 0, "byteOffset": integer >= 0 }`.
  - `ifNoneMatchRevision`: optional `integer >= 0`; if entry's current `detailRevision` matches, node replies immediately with `{ notModified: true, items: [], hasMore: false, nextCursor: null }`.
- **Response (`SessionEntryDetailResult`, strictly `<= 256 KiB` including envelope):**
  - Required: `sessionId`, `entryId`, `traceEntryId`, `detailRevision`, `notModified`, `items: DetailPageItem[]`, `hasMore`, `nextCursor: DetailPageCursor | null`.
  - **`DetailPageItem` discriminated union (`kind`):**
    - `tool_input`: `{ kind, partIndex, encoding: "json"|"text", data, slice: TextByteSlice }`
    - `tool_output`: `{ kind, partIndex, encoding: "json"|"text", data, slice: TextByteSlice }`
    - `terminal`: `{ kind, partIndex, terminalId, command, exitCode, output, slice: TextByteSlice }`
    - `diff`: `{ kind, partIndex, path, isDeleted, addedLines, removedLines, oldText, newText, slice: DiffTextSlice }` where `DiffTextSlice` tracks byte offsets cleanly across `oldText` then `newText` (`section: "old"|"new"`, `offsetBytes`, `lengthBytes`, `totalOldBytes`, `totalNewBytes`, `isComplete`) so even a multi-megabyte diff paginates cleanly in `<= 256 KiB` frames!
    - `thought`: `{ kind, partIndex, text, slice: TextByteSlice }`
    - `shell_stdout` / `shell_stderr`: `{ kind, partIndex, data, slice: TextByteSlice }`
    - `image` (`ImageAssetRef` — **zero base64**):
      ```json
      {
        "kind": "image",
        "partIndex": 3,
        "assetId": "content:0",
        "mimeType": "image/png",
        "byteSize": 5242880,
        "width": 1920,
        "height": 1080,
        "sha256": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "source": {
          "kind": "entry_asset",
          "sessionId": "sess-example-001",
          "entryId": "ent-tc-001",
          "traceEntryId": null,
          "assetId": "content:0"
        }
      }
      ```

### 4.5 Images via Existing HTTP Byte Channel (Zero Base64 Over WebSocket)

Reuse `polyglot-server`'s existing zero-buffer reverse-pull HTTP pipe (`GET /v1/nodes/{nodeId}/files/raw` -> WS `node.file.stream.pull` -> Node `PUT /v1/nodes/{nodeId}/file-streams/{streamId}`, `internal/hub/file_stream.go:20-557`):

- **Extend `GET /v1/nodes/{nodeId}/files/raw`** (or add sibling alias `GET /v1/nodes/{nodeId}/sessions/{sessionId}/entries/{entryId}/assets/{assetId}`) to accept entry-bound asset queries (`sessionId`, `entryId`, optional `traceEntryId`, `assetId`, optional `maxWidth`, `If-None-Match`).
- **Extend `node.file.stream.pull` payload** with a typed `source` union:
  - `{ kind: "path", path, workspacePath }` (existing disk files inside `allowedRoots` — used by user attachments and Markdown images)
  - `{ kind: "entry_asset", sessionId, entryId, traceEntryId, assetId }` (reads the entry from RAM / SQLite / `LocalSessionRecord` on the owning node, base64-decodes the indexed `ContentBlock::Image` on the fly, verifies `ETag`/`If-None-Match`, optionally downscales if `maxWidth` requested, and streams raw bytes directly to `PUT /v1/nodes/{nodeId}/file-streams/{streamId}`).
- **Client fetching:**
  - Desktop & Mobile: reuse `HubRelayClient` HTTP byte stream + `PdaRemoteMediaCache` (keyed by `sha256` / `ETag`).
  - Web: replace WS `node.file.read` image path with `fetch(url, { headers: { Authorization: "Bearer ..." } })` -> `Blob` -> `URL.createObjectURL(blob)` (revoked on unmount/eviction), matching `NativeMediaPdfPlugin.tsx`.
  - **Zero DB schema change, zero migration:** historical SQLite/JSON entries containing inline base64 images are decoded on demand by the owning host only when a user opens that entry and requests the asset.

### 4.6 Running Tool / Live Entry Detail Streaming

Decouple **historical catch-up** (`session.entry.detail.get`) from **live tail streaming** (`session.entry.detail.subscribe` / `unsubscribe` / `delta`) so multi-client fan-out requires zero per-client cursor state on the Node:

1. **User opens a running entry (`status == "in_progress"` / streaming `thought` / running `local_shell`):**
   - Client calls `session.entry.detail.get` (paginating to current tail at `detailRevision = R`) and sends `session.entry.detail.subscribe`:
     ```json
     {
       "nodeId": "node-example-01",
       "sessionId": "sess-example-001",
       "entryId": "ent-tc-001",
       "traceEntryId": null,
       "afterRevision": 3
     }
     ```
2. **Hub Ref-Counted Subscription Management (`detailSubs` & `peerDetailSubs`):**
   - Hub tracks `detailKey = (nodeId, sessionId, entryId, traceEntryId)` separately from `h.subs`, enforcing a per-peer ceiling (e.g., `maxDetailSubsPerPeer = 16`, returning `detail_subscription_limit` on abuse).
   - Hub forwards `session.entry.detail.subscribe` to the owning Node **only on `0 -> 1` ref-count transition**.
   - Incoming `session.entry.detail.delta` frames from the Node are routed **strictly to `detailSubs[detailKey]`** (never broadcast to other session subscribers who did not open the entry).
   - On `session.entry.detail.unsubscribe`, `session.unsubscribe`, or peer WS disconnect, Hub removes the peer from `detailSubs` and forwards `session.entry.detail.unsubscribe` to the Node immediately on `1 -> 0` transition.
3. **Live Delta Frame (`session.entry.detail.delta`, 16 ms coalesced, strictly `<= 256 KiB`):**
   - Required: `sessionId`, `entryId`, `traceEntryId`, `detailRevision`, `ops: DetailDeltaOp[]`.
   - `DetailDeltaOp` variants (explicitly handling `acpd-core`'s mixed append vs. full-replace ACP semantics):
     - `append`: `{ op: "append", partIndex, kind, offsetBytes, data }` — for append-only streams (`terminal` output deltas, `thought` chunks, `shell_stdout`/`shell_stderr`, or prefix-preserving `tool_output`).
     - `part_replaced`: `{ op: "part_replaced", item: DetailPageItem }` — when upstream ACP `tool_call_update` replaces `content`/`rawOutput`/`diff` and the full item fits in `<= 256 KiB`.
     - `part_invalidated`: `{ op: "part_invalidated", partIndex, kind, byteSize }` — lightweight (~120 B) notice when a full-replacement update exceeds `256 KiB`; the opened client pulls fresh pages via `session.entry.detail.get`.
     - `asset_added`: `{ op: "asset_added", asset: ImageAssetRef }` — when a running tool emits a new image (zero base64).
     - `entry_settled`: `{ op: "entry_settled", finalStatus, detailRevision }` — emitted once upon entry completion/finalization; Hub and Node immediately tear down the detail subscription.
4. **Collapse / Reconnect Rule:**
   - Collapsing the card sends `session.entry.detail.unsubscribe` immediately.
   - On WS disconnect/reconnect, client clears all active detail subscriptions and **never auto-resubscribes** (Rule 4).

### 4.7 Pending Approval Exception (Rule 6)

- `approval.requested` (`ApprovalRequestedEvent`) and `session.snapshot.pendingApprovals` carry **full** `PendingPermissionPayload` (`toolCall` with full command/arguments/diff), `PendingQuestionPayload` (full `questions[]` & options), and `PendingCrossSessionDispatch` (full target & prompt).
- **Schema hygiene fix bundled into Phase 2:** Align `acpd-core/src/runtime/approval.rs:340-416` (`ElicitationRequest` JSON emitted into `ApprovalRequestedEvent.question`) with the canonical `PendingQuestionPayload` schema in `hub-protocol-v1.schema.json` and add a golden fixture for `approval_requested_question`.
- See §6.5 regarding the collision when a single pending approval payload itself exceeds 256 KiB.

### 4.8 Error Codes

| `ErrorPayload.code` | `retryable` | When Emitted | Required Client Behavior |
|---|---|---|---|
| `invalid_payload` | `false` | Missing required catalog/detail field, unknown field, or forbidden legacy heavy field (`rawInput`/`rawOutput`/`content`/`consolidatedDiffs`) | Fail fast; surface version mismatch banner ("Client/Node upgrade required"); do not retry |
| `entry_not_found` | `false` | `(sessionId, entryId[, traceEntryId])` does not exist on Node | Show "Entry unavailable" in detail panel; stop |
| `detail_not_available` | `false` | Entry or requested `kinds` has no detail payload | Render empty detail state; stop |
| `invalid_cursor` | `false` | Malformed, out-of-range, or non-UTF-8-boundary cursor | Stop pagination; offer manual reload |
| `detail_revision_changed` | `false` | Running entry mutated between paginated `detail.get` pages | At most 1 restart from `cursor: null` per user open; on 2nd consecutive hit, stop and show manual "Refresh" |
| `asset_not_found` | `false` | Requested `entry_asset` `(sessionId, entryId, assetId)` missing | Render broken-image placeholder; stop |
| `asset_too_large` | `false` | Asset exceeds HTTP byte channel max (`64 MiB`) | Render size-exceeded notice; stop |
| `detail_subscription_limit` | `false` | Client exceeded concurrent open `detailSubs` cap (`16`) | Reject new open or close oldest; do not retry loop |
| `payload_too_large` | `false` | Defensive Edge guard if an outbound frame ever exceeded `256 KiB` | Stop; log bug; never auto-retry same request |
| `session_not_found` | `false` | Target `sessionId` unknown on Node | Stop |
| `node_offline` | `true` | Target Node disconnected during RPC | Show offline state; retry only on manual user action |
| `forbidden` | `false` | Cross-tenant or unauthorized node/session access | Stop |
| `unsupported_type` | `false` | Hub/Node does not recognize message type (e.g. un-upgraded peer) | Surface upgrade notice; do not retry |

### 4.9 Single-Writer Ownership Matrix (`AGENTS.md §1`)

| Field / Surface | Authoritative Writer | Read-Only Peers |
|---|---|---|
| `CatalogEntry.seq`, `textSlice`, `details`, `detailRevision`, `changedFiles`, `portal` | Owning Node Relay Projector (`RelayHostHandler` / `PdaRelayHostBridge` / `acpd-daemon`) | Hub, Remote Clients |
| `SessionEntriesPageResult.{hasMoreBefore, nextBeforeCursor, totalEntryCount}` | Owning Node Relay Projector | Hub, Remote Clients |
| `SessionEntryDetailResult.{detailRevision, items, hasMore, nextCursor}` | Owning Node Relay Projector | Hub, Remote Clients |
| `detailSubs` / `peerDetailSubs` ref-count & cleanup | Hub (`polyglot-server`) | Nodes (act on Hub `0->1`/`1->0`), Clients (explicit open/close) |
| `ApprovalRequestedEvent` full payload & single-winner arbitration | Owning Node (origin) + Hub (`polyglot-server`, single-winner resolution) | Remote Clients |
| Local SQLite / `LocalSessionStore` full entries | Embedding Host (`Desktop` / `Mobile`) consuming in-process `acpd-ffi` | Remote Clients (never mutate) |

### 4.10 Schemas & Golden Fixtures to Update (Phase 2)

1. **`polyglot-acpd` (SoT):**
   - `spec/hub-protocol-v1.schema.json` (fold in `spec/drafts/catalog-detail-protocol.schema.json`; remove `consolidatedDiffs` from `SessionSnapshot`, `bytesBase64` from wire `QueuedPromptItem`, heavy fields from `TranscriptEntry` / `tool_call_patch`; add `session.entries.page[.result]`, `session.entry.detail.{get,result,subscribe,unsubscribe,delta}`, `thought_patch`, `local_shell_patch`, `node.file.stream.pull` `entry_asset` source).
   - `spec/fixtures/hub_protocol_v1_golden.json` (migrate all `session_snapshot*`, `session_delta*`, `landed_trace*` fixtures to catalog form; add golden cases for: `session_entries_page_{req,res}` including multi-page oversized text slice, `session_entry_detail_{get,res}` covering text pagination + diff + `image` `ImageAssetRef`, `session_entry_detail_{subscribe,delta,unsubscribe}`, `node_file_stream_pull_entry_asset`, `approval_requested_question`, and negative rejection cases).
   - `crates/acpd-core/tests/hub_contract.rs` & `crates/acpd-core/src/state/tests.rs`.
   - *(Unchanged: `spec/acp-extensions.schema.json`, `spec/knowledge-v1.schema.json`.)*
2. **`polyglot-server`:**
   - `internal/protocol/testdata/hub-protocol-v1.schema.json` (byte-for-byte sync from `polyglot-acpd`).
   - `internal/protocol/testdata/hub_protocol_v1_golden.json` (byte-for-byte sync from `polyglot-acpd`).
   - `internal/protocol/schema_contract_test.go`, `internal/protocol/protocol_test.go`, `internal/hub/oversize_circuit_breaker_test.go`.
   - `ext/docs/openapi-v1.yaml` + `ext/docs/docs_test.go` (entry-asset query parameters / endpoint).
3. **`polyglot-client`:**
   - `app/test/fixtures/hub_protocol_v1_golden.json` (byte-for-byte sync from `polyglot-acpd`).
   - `app/test/services/hub_protocol_contract_test.dart`, `app/test/helpers/fake_acpd_engine_bridge.dart`.
   - `packages/polyglot_core/test/sot_contracts_test.dart`, `shared_mobile_contracts_test.dart`, `hub_outbound_frame_guard_test.dart`, plus new 256 KiB pagination budget golden suite.
   - `app/test/services/relay_snapshot_wire_budget_test.dart`, `relay_host_pagination_test.dart`, `relay_file_stream_uploader_test.dart`.
4. **`polyglot-mobile`:**
   - `test/fixtures/hub_protocol_v1_golden.json` (byte-for-byte sync from `polyglot-acpd`).
   - `test/domain/hub_protocol_golden_contract_test.dart`, `test/support/wire_fixtures.dart`.
   - `test/pda_relay_host_bridge_test.dart`, `test/pda_session_mirror_test.dart`, `test/polyglot_tool_portal_mobile_test.dart`.
5. **`polyglot-web`:**
   - `src/core/c2c/__fixtures__/hub_protocol_v1_golden.json` (byte-for-byte sync from `polyglot-acpd`).
   - `src/core/c2c/hubProtocolContract.test.ts`, `remoteSessionState.test.ts`, `hubSocket.test.ts`, `TranscriptEntryList.test.tsx`.

---

## 5. Merge & Production Rollout Order

### Dependency & Deployment Constraints

- **Package/Binary dependencies:**
  1. `polyglot-acpd` is the protocol SoT (`spec/`), builds `acpd-ffi` (consumed by Desktop & Mobile), and builds `acpd-daemon` (pinned in `polyglot-server/acpd-daemon.lock.json` for `c2s`).
  2. `polyglot-client` owns `packages/polyglot_core` & `packages/polyglot_ui_kit`, pinned by exact git commit SHA in `polyglot-mobile/pubspec.yaml` (`scripts/check_pinned_client_refs.py`).
  3. `polyglot-web` is a standalone static SPA (NOT embedded in `polyglot-server`).
- **Auto-deploy hazard:** Pushing/merging to `polyglot-server` `main` triggers `.github/workflows/container.yml` -> GHCR `relay` image -> AWS Lambda webhook -> `polyglot-infra-selfhosted` deploy to production Lightsail in **~4 minutes**.
- **Strict zero-compat hazard:** Because missing required fields are rejected immediately with `invalid_payload` (and `polyglot-server` returns `unsupported_type` for unknown message types), **any mismatch between deployed `polyglot-server`, live Desktop host, live Mobile app, and live Web SPA breaks remote sessions**.

### Option A: Strict Single-PR Hard Cutover (Literal Zero-Compat, Planned 5–10 Min Maintenance Window)

Use this order if `polyglot-server` enforces strict catalog validation in a single PR:

| Step | Repo / Action | Live Impact | Gate Before Next Step |
|---:|---|---|---|
| **1** | **Merge `polyglot-acpd` PR** (SoT schema + golden fixtures + Rust catalog/detail projector + `acpd-daemon` asset stream + `acpd-ffi`/`acpd-daemon` build) | None (no auto-deploy) | CI green; release/publish `acpd-ffi` & `acpd-daemon` artifacts |
| **2** | **Merge `polyglot-client` PR** (`polyglot_core` 256 KiB pager & wire types + Desktop `RelayHostHandler` + Desktop UI + `polyglot_ui_kit`) | None until Desktop binary is restarted | CI green; record `polyglot-client` `main` SHA; **pre-build new Desktop binary locally (do NOT launch against prod yet)** |
| **3** | **Merge `polyglot-mobile` PR & `polyglot-web` PR in parallel** (Mobile pins Step 2 `client` SHA; implements `PdaRelayHostBridge` 256 KiB pager + detail UI; Web implements detail UI + HTTP Blob images) | None until APK installed / static `dist/` published | CI green; **pre-build signed Mobile APK & Web `dist/` locally (do NOT cut over yet)** |
| **4** | **Begin Maintenance Window -> Merge `polyglot-server` PR** (adds `session.entry.detail.*` routes, `detailSubs`, `entry_asset` HTTP pipe, strict catalog validation, `acpd-daemon.lock.json` bump) | **T+4 min:** Prod Lightsail deploys; old Desktop/Mobile/Web connections fail with `invalid_payload` | Confirm `GET /v1/health` reports the new server SHA (~4 min after merge) |
| **5** | **Immediate Coordinated Device Cutover:** restart Desktop with Step 2 binary, install/launch Step 3 Mobile APK, deploy Step 3 Web `dist/` | **Service restored across all devices** | Smoke-test snapshot `<= 256 KiB`, unopened detail count `= 0`, tool image HTTP stream, approval flow |

> **Critical invariant for Option A:** **NEVER merge `polyglot-server` (Step 4) until Steps 1–3 are merged AND new Desktop/Mobile/Web binaries are already built and ready to swap locally.** Merging `polyglot-server` early locks out all running devices 4 minutes later until builds finish.

### Option B: Two-Step Server Merge (Zero Unplanned Outage, Still Zero Legacy Compat in Clients/Hosts)

If you want to avoid even a 5–10 minute synchronized device swap while keeping **zero legacy compatibility code in `acpd`, `client`, `mobile`, and `web`**:

1. **Merge `polyglot-server` PR 1 (Route-Enablement Only):** Adds `session.entry.detail.*` routes, `detailSubs`, `session.entries.page.result`, `session.diffs.read`, and `entry_asset` on `GET /v1/nodes/{nodeId}/files/raw`, while keeping `session.snapshot`/`session.delta` pass-through (exactly as `origin/main` already does). Auto-deploys in ~4 min with **zero outage** for running devices.
2. **Merge & roll out `polyglot-acpd` -> `polyglot-client` (Desktop) -> `polyglot-mobile` + `polyglot-web`:** Build and install each upgraded client/host (each already strictly rejects legacy payloads). Once Desktop, Mobile, and Web are swapped onto the new binaries, all traffic is 100% Catalog/Detail immediately.
3. **Merge `polyglot-server` PR 2 (Strict Hub Gate & `acpd-daemon` Lock Bump):** Turns on strict catalog/detail field validation on Hub + updates `acpd-daemon.lock.json` + syncs golden fixtures. Auto-deploys in ~4 min with **zero outage** because all live peers are already upgraded.

*(Decision between Option A and Option B is escalated in §8.)*

---

## 6. Design Critique: Weak Spots & Structural Tensions

The following gaps and contradictions were verified directly against `origin/main` across the five repositories and MUST be resolved or explicitly accepted before Phase 2 implementation begins:

### 6.1 Lockstep Rollout vs. 4-Minute Server Auto-Deploy (`polyglot-server`)
Strict zero-compat on `polyglot-server` collides physically with asynchronous device upgrades (Desktop rebuild + Mobile APK sideload/install + Web deploy). Under Option A, any build failure or delay in installing Mobile/Desktop turns a 4-minute server deploy into a prolonged self-lockout. Option B eliminates this operational risk without introducing any legacy compatibility code into clients or hosts.

### 6.2 Contradiction: "Zero Tool-Name/Field-Name Whitelists" vs. Session Portals & Mobile Room Mode
The approved design forbids tool-name or field-name whitelists/blacklists, yet:
- **Session Portals** (`PolyglotToolPresenter` in `polyglot_ui_kit`, Web `describeBranchMcpTool`) MUST render clickable target session/branch portals **while the tool row is collapsed** (Rule 4 forbids auto-fetching details to discover portal targets!).
- **Mobile Room Mode** (`RoomActionWhitelist`) MUST hide `polyglot_kb_*` / `update_plan` / `polyglot_set_*` housekeeping tools and render action pills for `pu_*` Phone-Use tools without opening them.
- Upstream ACP providers (`agy`, `claude`, `codex`) emit Polyglot MCP calls as generic `tool_call` entries whose target IDs live only inside `rawInput` / `rawOutput`.

**Candid verdict:** You cannot simultaneously have (a) zero producer-side inspection of first-party Polyglot MCP tool payloads, (b) zero detail fetches on unopened rows, and (c) working collapsed session portals & Room Mode pills.
**Cleanest resolution:** Keep the **wire** 100% strongly typed (`toolName` + `portal: SessionPortalMeta | null`) with zero generic heuristic whitelists, and project `portal` **strictly on the producer side from Polyglot's own first-party `acpd-core::mcp` schema contract (ADR 0005)** (ideally attached via structured `_meta` by our MCP servers for new calls, plus narrow first-party projection for legacy persisted entries).

### 6.3 Existing HTTP Byte Channel Only Serves Disk `path` — Not In-Memory/SQLite Tool Base64 Images
`GET /v1/nodes/{nodeId}/files/raw` + `node.file.stream.pull` currently serves **only filesystem paths inside `allowedRoots`**. However:
- `acpd-core` keeps tool-generated `ContentBlock::Image` base64 **strictly in memory** (never writes to disk); Desktop/Mobile persist it inside `transcript_entries.payload_json` / `<sessionId>.json`.
- Because DB schema and old data are NOT migrated, existing sessions containing 3× 5 MB images have **no file path on disk**.
- Furthermore: (1) `acpd-daemon` does **not** implement `node.file.stream.pull` at all; (2) `polyglot-web` does **not** call `GET /v1/nodes/{nodeId}/files/raw` (still uses WS `node.file.read` base64); (3) Mobile-as-host caps file streams at **`8 MiB`** (`hardMaxRemoteFileReadBytes = 8 MiB`) vs Desktop `50 MiB` and Server `64 MiB` — a single 10 MiB image on a Mobile host would fail!

**Resolution proposed in §4.5:** Extend `node.file.stream.pull` with typed `source: { kind: "entry_asset", ... }`, implement it in Desktop, Mobile (raising/aligning cap with server), and `acpd-daemon`, and migrate Web to HTTP `fetch` + `Blob` URL.

### 6.4 Unstructured Base64 Duplicated Inside `rawOutput`
The incident notes that an image generator's base64 can appear in **both** `content[]` (typed `ContentBlock::Image`) and `rawOutput` (untyped JSON/string).
- In the **Catalog**, both `content[]` and `rawOutput` are completely absent — so the catalog stays tiny and safe.
- However, once the user **opens** that tool's **Detail**, `content[]` images become lightweight `ImageAssetRef` pointers (HTTP channel), whereas an untyped 5 MB base64 string sitting inside `rawOutput` is still serialized text — meaning `session.entry.detail.get` will paginate 5 MB of useless base64 JSON across ~25 pages of 256 KiB! It won't break the 256 KiB wire ceiling, but it wastes bandwidth and produces unreadable raw output unless either: (a) we accept paginated raw text for unstructured `rawOutput`, or (b) the detail extractor deduplicates exact base64 strings already extracted from `content[]` (replacing only exact byte-matched duplicates with an `assetId` reference — no heuristic sniffing, pure exact match against `content[]` images!).

### 6.5 Collision Between Rule 6 (Full Approval Payload) and Rule 3 (256 KiB Hard Ceiling) + Snapshot Skeleton Bloat
1. **Large Approval Payloads:** If an agent requests permission for a `write_file` call carrying a 400 KiB file body, Rule 6 ("等待用户决定的审批必须携带完整内容，不能让人对着标题批准") and Rule 3 ("每页不超过 256 KiB（含信封）") directly collide. Embedding `pendingApprovals` inside `session.snapshot` can also leave zero or negative byte budget for `entries[]`.
   - **Proposed resolution (needs sign-off):** Deliver full approval payloads via dedicated `approval.requested` frames (which `polyglot-server` already replays on `session.subscribe` at `session_relay.go:84-93`) with a separate approval-frame ceiling (e.g., `1 MiB`, or paginated approval preview if > 256 KiB), and keep `session.snapshot` carrying either lightweight approval IDs or enforcing `entries: []` overflow fallback when metadata consumes the snapshot budget.
2. **Non-Entry Snapshot Skeleton Bloat:** `SessionSnapshot` also includes `configOptions`, `availableCommands`, `sideBranches`, `branchHandles`, `queuedPrompts`, and `steerBuffer`. A session with dozens of side branches or large queued `quotedText` can push the snapshot skeleton itself near or over 256 KiB even with 0 entries.
   - **Minimum fix:** Strip `bytesBase64` from `QueuedPromptItem.attachments` on wire, and add the `entries: []` + `hasMoreBefore: true` overflow fallback defined in §4.2 (plus optional pagination/capping of `queuedPrompts` quoted previews if needed).

### 6.6 Embedded `acpd-ffi` Local Persistence Boundary
`acpd-core` is stateless-disk; Desktop SQLite and Mobile `LocalSessionStore` rely on receiving full entries from `acpd-ffi` to persist transcripts. Stripping details inside `acpd-core::state` would silently corrupt local persistence on both Desktop and Mobile. Catalog projection MUST sit at the **Network Relay Wire boundary** (`RelayHostHandler`, `PdaRelayHostBridge`, `acpd-daemon` WS layer), never inside `acpd-core`'s local FFI persistence stream.

### 6.7 Upstream ACP `tool_call_update` Is Full-Replacement, Not Append-Only
Audit of `acpd-core/src/state/acp_updates.rs:459-477` confirms that only `_meta.terminal_output_delta` is incremental; `content[]`, `rawInput`, and `rawOutput` are **full replacements** on every `tool_call_update`. Therefore, running-tool detail streaming CANNOT assume append-only byte deltas — §4.6 explicitly defines `append`, `part_replaced` (`<= 256 KiB`), and `part_invalidated` (`> 256 KiB` -> client pulls fresh paginated slices) to avoid either silent corruption or 256 KiB violations.

### 6.8 Single-Socket Burst Head-of-Line Risk at 1 Mbps Remains Possible
At 1 Mbps (`125 KB/s`), one `256 KiB` frame transmits in ~2.1s — safely under the `10s` Pong/write timeout. However, if a Node bursts 5 consecutive `256 KiB` frames onto `priorityCh` (e.g., multiple subscribed sessions resyncing simultaneously, or a large unpaginated `node.inventory` containing full `modelConfigOptions` + `availableCommands` + 50 sessions), total queued bytes exceed `1.25 MiB` (> 10s at 1 Mbps) and can STILL trip the 10s Pong timeout.
- **Recommendation:** Enforce single-flight per-session pagination on clients, keep `session.entries.page.result` / `session.entry.detail.result` paced (not bursting multiple pages concurrently on one WS), and track `node.inventory` size as a follow-up guard.

### 6.9 Four Non-Tool Wire Leaks & `polyglot-server/ext/chat` Archival
Besides `ToolCallEntry` and `ThoughtEntry`, the audit found four more leaks that MUST be included in Phase 2 or the 256 KiB guarantee breaks:
1. `AssistantMessageEntry.landedTrace` (must store catalog-form entries only)
2. `LocalShellEntry.stdout` / `stderr` (must move to on-demand detail)
3. `SessionSnapshot.consolidatedDiffs` (must be removed from `session.snapshot`; route `session.diffs.read` in `polyglot-server` for Desktop remote `ReviewTab`)
4. `QueuedPromptItem.attachments[].bytesBase64` (must not appear on wire)
Additionally, `polyglot-server/ext/chat` (`FetchSessionSnapshot`) archives bound cloud workers to SQLite before stopping them; if `acpd-daemon` sends catalog-only snapshots, `ext/chat` needs an explicit archive fetch or detail drain before worker shutdown.

### 6.10 Multi-Language Pagination Parity & Secondary UX Shifts
- **`polyglot_core` (Dart) vs. `acpd-core` (Rust):** `polyglot_core` unifies Desktop and Mobile hosts, while `acpd-daemon` (Rust) requires a mirrored Rust implementation of the exact same 256 KiB budget & cursor algorithm validated by shared golden tests.
- **UX behavior changes to confirm:**
  1. Mobile Studio mode currently auto-expands streaming `ThoughtEntry` (`transcript_entry_card.dart:608-666`); under Rule 4, thoughts MUST start collapsed and fetch/stream only on user tap.
  2. Desktop remote in-thread `Ctrl+F` (`transcript_search_bar.dart`) will search catalog fields + locally cached details (not unexpanded thoughts/shell output) unless backed by `session.search` RPC.
  3. Web & Desktop `TurnGraph` thought nodes show duration/status rather than `thought.text.slice(0, 96)`.
  4. **Fail-fast handshake:** Staying on `protocolVersion: 1` rejects old peers on first `session.snapshot`/`session.delta` (`invalid_payload`); bumping `protocolVersion: 2` rejects old peers immediately at `auth.authenticated` / `node.register` handshake with a clearer upgrade prompt.

---

## 7. Acceptance Criteria (For Subsequent Implementation Phases)

All verification tests MUST assert observable external behavior and MUST NOT bind to internal implementation details:

1. **Multi-Image Session First-Page Budget & Zero-Prefetch Invariant:**
   - Given a session containing **3× 5 MiB images** (embedded in tool call `content[]` and/or `rawOutput`), the initial `session.snapshot` (and any first catalog page) MUST be **`<= 256 KiB`** (complete UTF-8 encoded envelope bytes).
   - When the user never expands any detail entry (including across scrolling, reconnects, and re-subscriptions), total `session.entry.detail.*` requests MUST be **`0`** and total HTTP file/asset requests for tool images MUST be **`0`**.
2. **Lossless, Order-Preserving Exhaustive Pagination:**
   - Paginating continuously from the newest catalog page to `hasMoreBefore == false` MUST deliver every entry with **zero omissions, zero duplicates, and exact monotonic order**, including sessions containing a **single prose entry (`user_prompt` or `assistant_message`) exceeding 256 KiB** (spanning multiple pages with UTF-8 multi-byte characters at slice boundaries).
   - Paginating an entry's detail (`session.entry.detail.get`) to `hasMore == false` MUST reconstruct the exact original `tool_input`, `tool_output`, `diff`, `terminal`, `thought`, or `shell_stdout`/`shell_stderr` bytes without loss or duplication.
3. **1 Mbps Throttled Link Liveness:**
   - Opening the 3× 5 MiB image session over a link rate-limited to **1 Mbps** MUST complete catalog load without disconnecting due to WebSocket Ping/Pong or write heartbeat timeout.
4. **Full Pending Approval Visibility:**
   - Pending `permission`, `question`, and `cross_session_dispatch` approvals MUST render complete decision content (command/arguments/diff, all questions/options, target/prompt) immediately without requiring a separate detail expansion.

---

## 8. Open Decisions Requiring Sign-Off Before Phase 2

1. **Rollout Strategy (§5 & §6.1):** Choose **Option A** (single-PR hard cutover with ~5–10 min planned downtime after pre-building Desktop/Mobile/Web) vs. **Option B** (two-step `polyglot-server` merge: PR 1 adds new routes with zero outage -> upgrade all hosts/clients -> PR 2 enables strict Hub validation; still zero legacy compat code in clients/hosts).
2. **Session Portal & Room Mode Metadata (§6.2):** Approve projecting strongly-typed `portal: SessionPortalMeta | null` and `toolName: string | null` on `ToolCallCatalogEntry` on the **producer** side from Polyglot's first-party `acpd-core::mcp` contract (ADR 0005), OR accept that unopened session portals / Room Mode pills would stop working until tapped?
3. **Pending Approval > 256 KiB Collision (§6.5):** When a single `PendingPermissionPayload` itself exceeds 256 KiB (e.g., giant `write_file`), should `approval.requested` carry a higher dedicated cap (e.g., `1 MiB` separate from the 256 KiB catalog page budget, with `session.snapshot` carrying approval IDs / replayed via `approval.requested`), OR should oversized approval diffs also paginate on demand while keeping full command/metadata inline?
4. **Duplicated Base64 Inside Untyped `rawOutput` (§6.4):** When the user opens a tool's detail, should exact base64 strings matching an already-extracted `content[]` `ContentBlock::Image` be replaced with a pointer to that `assetId`, OR left as paginated raw JSON text across ~25 detail pages?
5. **Protocol Version Bump (§6.10):** Keep `version: 1` (strict field validation rejects old peers on first `session.snapshot` / `session.delta`), OR bump `protocolVersion: 2` on `node.register` / `auth.authenticated` so mismatched peers fail fast at connection handshake?
6. **Mobile Host HTTP File Stream Ceiling (§6.3) & Mobile Studio Thought Auto-Expand (§6.10):** Confirm raising Mobile host `hardMaxRemoteFileReadBytes` from `8 MiB` toward Desktop/Server (`50–64 MiB`), and confirm changing Mobile Studio streaming thoughts to stay collapsed by default (0 detail requests until tapped).
