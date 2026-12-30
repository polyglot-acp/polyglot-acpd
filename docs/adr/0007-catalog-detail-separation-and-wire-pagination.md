# ADR 0007: Catalog/Detail Wire Separation, Unified 256 KiB Pagination, and On-Demand Entry Details

- **Status:** Draft (Phase 1 — Design, Schema Proposal & Implementation Breakdown)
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

Remote sessions multiplex transcript snapshots, incremental deltas, RPCs, and RFC 6455 Ping/Pong keepalive over a single WebSocket connection. When a Node uploads a multi-megabyte `session.snapshot` over a constrained link, Pong frames queue behind the large data frame on the same TCP connection and exceed the heartbeat liveness timeout, causing spurious disconnects and reconnect storms.

Codebase inspection across all five repositories confirms the exact root causes:

1. **Single-socket heartbeat starvation:** `polyglot-server` enforces a `25s` RFC 6455 Ping interval with a `10s` Pong timeout and `10s` write timeout (`internal/hub/conn.go:25-27, 373-405`). A single multi-megabyte snapshot frame easily consumes > 10 seconds on a 1 Mbps link, starving Pong delivery.
2. **Pack-to-8-MiB Desktop budget & `_capWireEntry` bypass:** Desktop `RelayHostHandler` sets `maxSnapshotPayloadBytes = 8 MiB` (`polyglot-client/app/lib/services/relay/relay_host_handler.dart:70-79`) and packs entries until the 8 MiB budget fills (`relay_host_serialization.dart:42-97`). `_capWireEntry` (`relay_host_serialization.dart:193-237`) only truncates top-level `String` fields (`output`, `stdout`, `stderr`, `rawOutput` when `String`) and caps `rawInput` to 4 KiB; `List`-typed `content[]` blocks (including base64 `ContentBlock::Image` and full `diff` payloads) and `Map`/`List`-typed `rawOutput` bypass truncation completely. An image-producing `tool_call` can embed the same multi-megabyte base64 image in both `content[]` and `rawOutput`.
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

Separate transcript wire payloads strictly **by field type**, never by byte-size heuristic thresholds and never by ad-hoc tool-name or field-name blacklists/whitelists on the wire:

1. **Catalog (`session.snapshot`, `session.delta`, `session.entries.page`):**
   - Carries user and assistant prose text, tool call summary metadata (title, kind, status, duration, changed files with added/removed line counts, strongly-typed detail part descriptors with kind and byte size, opaque `detailTag`, and producer-projected `portal` / `toolName` metadata from Polyglot's first-party MCP contract), thought/shell timing & detail descriptors, and control-plane session state (`header`, `plan`, `usage`, `backgroundTasks`, `sideBranches`, `queuedPrompts` without binary blobs, `pendingApprovalIds`).
   - All catalog fields are **strongly typed and required** (no untyped `rawInput`, `rawOutput`, `content[]`, `diffs`, `thought.text`, `local_shell.stdout/stderr`, or `consolidatedDiffs` on catalog wire frames).
2. **Detail (on-demand per entry/approval, paginated via pull):**
   - Tool input (`tool_input`), tool output (`tool_output`), file diffs (`diff`), terminal output (`terminal`), reasoning/thought prose (`thought`), local shell streams (`shell_stdout`, `shell_stderr`), image descriptors (`image`), and oversized pending approval detail payloads.
   - Fetched **only** when a user explicitly opens an entry or scrolls past page 1 of an oversized approval (`session.entry.detail.get`), paginated under the exact same 256 KiB budget.
   - Exact base64 strings inside `rawOutput` that byte-match an extracted `content[]` `ContentBlock::Image` are replaced with an `assetId` reference (`{ "$polyglotAssetRef": "<assetId>" }`) — exact byte match only, zero heuristic sniffing.
   - Binary image bytes travel **exclusively over the existing HTTP byte channel** (`GET /v1/nodes/{nodeId}/files/raw` backed by `node.file.stream.pull` -> `PUT /v1/nodes/{nodeId}/file-streams/{streamId}`), never inside WebSocket JSON.
3. **Unified 256 KiB Envelope-Inclusive Wire Budget:**
   - Every catalog page (`session.snapshot`, `session.entries.page.result`, `session.delta`), every detail page (`session.entry.detail.result`), and every `approval.requested` frame MUST fit within **`256 KiB` (`262,144` UTF-8 bytes), including the full outer `HubEnvelope`**.
   - Oversized single prose entries (`user_prompt.text`, `assistant_message.text`, etc.) are sliced cleanly across consecutive pages on UTF-8 scalar boundaries with **zero content loss**.
   - Shared Dart budgeting/pagination library lives in `polyglot-client/packages/polyglot_core` (consumed by both Desktop `RelayHostHandler` and Mobile `PdaRelayHostBridge`), with an algorithmically identical Rust counterpart in `polyglot-acpd/crates/acpd-core` (for headless `acpd-daemon`), cross-verified by shared golden conformance fixtures.
4. **Zero Automatic Detail Fetching:**
   - Unopened remote entries MUST issue **0** detail requests and **0** file/image requests.
   - Scrolling, reconnecting, or re-subscribing to a session MUST NOT automatically pull entry details or resume previously opened detail cards.
   - Previously fetched details and images are served from local client cache (revalidated via opaque `detailTag` / `ETag` only on explicit user open/refresh).
5. **Running Entries via Pull-Driven Refresh (No Detail Subscriptions):**
   - While a tool (or thought / local shell) is running, `session.delta` updates **catalog status, `details` byte sizes, and opaque `detailTag` only** (throttled to `250 ms` for pure size/tag updates, flushed immediately on status/lifecycle transitions).
   - There is **no** separate detail subscription protocol or Hub subscription table. If a user currently has a running entry expanded, observing a new `detailTag` triggers a pull via `session.entry.detail.get` from the card's last `DetailPageCursor` (at most 1 in-flight request per card, coalescing intermediate changes, governed by the connection-wide single-flight page scheduler). Collapsing the card, leaving the session, or disconnecting stops all pulls immediately; reconnecting never auto-resumes.
6. **Pending Approvals (Full Metadata + Inline Page 1, Always Actionable):**
   - Every `approval.requested` frame (`<= 256 KiB`) carries complete decision metadata (`options`, `title`, `toolName`, `commandPreview`, `questions` / target summary) plus the **first page** of its detail payload inline (`inlineDetail`, `hasMoreDetail`, `nextDetailCursor`).
   - If the approval payload exceeds `256 KiB`, remaining pages are fetched on demand using the exact same `session.entry.detail.get` pagination when the user scrolls/expands.
   - **Approve / Reject actions remain immediately enabled** without requiring remaining pages to load (existing swipe-left Allow All behavior is preserved unchanged), and the UI MUST clearly indicate `"Content partially shown"` whenever `hasMoreDetail == true`.
7. **Wire Protocol Version Stays `1`:**
   - `HubEnvelope.version` remains `1` (`internal/protocol/envelope.go` rejects non-0/1 versions, which would break zero-downtime staged server rollout under Option B). Strict enforcement is applied at payload schema level after clients and hosts upgrade.

### 2.2 Explicit In-Process Persistence vs. Network Relay Wire Boundary

`polyglot-acpd` (`acpd-core`) is stateless-disk: Desktop (`polyglot-client/app`) persists full entries into local SQLite (`transcript_entries.payload_json`) and Mobile (`polyglot-mobile`) persists full entries into `<sessionId>.json` (`LocalSessionStore`) by consuming events from embedded `acpd-ffi`.

Therefore:
- **In-process FFI host boundary (`acpd-ffi` <-> embedding host persistence):** Continues to deliver complete internal engine events to the embedding host so local SQLite / `LocalSessionStore` keeps full `rawInput`, `rawOutput`, `content`, `thought.text`, and `stdout`/`stderr` without changing any database schema or losing offline history. Local Mobile sessions (which do not traverse the network) retain existing in-process behavior, including automatic thought expansion in Studio mode.
- **Network Relay Wire boundary (Node <-> Hub <-> Client):** Enforced at `RelayHostHandler` (Desktop), `PdaRelayHostBridge` (Mobile), and `acpd-daemon` WebSocket transport (Cloud/Headless Node). All frames crossing the Hub WebSocket strictly obey the Catalog/Detail contract.

### 2.3 Explicit Non-Goals

- **No database schema changes** (Desktop SQLite `transcript_entries`, Mobile `LocalSessionRecord` v2 JSON, Server `cloud_entries` SQLite remain untouched).
- **No historical data migration** (existing stored entries are projected to Catalog and served as Detail / HTTP assets on the fly).
- **No WebSocket heartbeat parameter changes** (`25s` Ping / `10s` Pong / `10s` write timeout stay untouched).
- **No legacy wire compatibility on clients/hosts** (once upgraded, missing required catalog fields or forbidden legacy detail fields on catalog wire frames are rejected immediately with `invalid_payload`).

### 2.4 Circle & Edge Invariants

- **Edge invariants (sender limit <= receiver limit, full encoded unit):**
  - Catalog, Detail, and Approval WS frames: sender enforces `encodedEnvelopeUtf8Bytes <= 262,144` (`256 KiB`) strictly below Hub inbound `16 MiB` (`internal/hub/conn.go:29`) and outbound `12 MiB` (`internal/hub/conn.go:30`, `polyglot_core` `defaultMaxOutboundFrameBytes`, `acpd-daemon/src/server.rs:30`).
  - HTTP binary file/asset streams: sender and receiver align on `<= 64 MiB` (`MaxFileStreamBytes`, `polyglot-server/internal/hub/file_stream.go:31`), enforced via streaming I/O (never buffering an entire file into RAM on Mobile or Desktop).
- **Circle invariants (every automatic cycle spends a finite budget; only user action or confirmed business success refills):**
  - **Connection-wide single-flight page scheduler:** Across the entire client WebSocket connection (all multiplexed sessions combined), at most **1** page-sized request (`session.subscribe` expecting snapshot, `session.entries.page`, `session.entry.detail.get`) may be in flight at any moment. Each slot is bound to a unique request ID and MUST be released **at most once** upon any of: matched result, matched error, per-page deadline (`15s`), WebSocket disconnect, or target session close/unsubscribe (§4.3). Timed-out requests MUST NOT auto-retry, and late responses are discarded by request ID without releasing a subsequent request's slot. Node hosts also serialize outbound page/snapshot writes one-at-a-time so concurrent multi-client requests cannot burst multiple `256 KiB` frames ahead of Ping/Pong.
  - **Open running-card refresh:** Driven strictly by host-throttled (`250 ms`) catalog `detailTag` changes while the card is actively open; max 1 in-flight request per card, intermediate tag updates coalesce to a single dirty bit; stops unconditionally on entry settlement, card collapse, session leave, or WS disconnect (zero auto-resume on reconnect).
  - **Deterministic error stop:** `invalid_payload`, `entry_not_found`, `detail_not_available`, `invalid_cursor`, `asset_not_found`, `asset_too_large`, `payload_too_large`, `forbidden`, `unsupported_type` all carry `retryable: false` and MUST NOT auto-retry.
  - **Cloud worker archival cap:** Bounded by `ARCHIVE_INITIAL_SNAPSHOT_TIMEOUT = 4s`, `MAX_ARCHIVE_DETAIL_PAGES_PER_ENTRY = 32`, `MAX_ARCHIVE_TOTAL_PAGES = 256`, `MAX_ARCHIVE_TOTAL_IMAGE_BYTES = 16 MiB` raw, and a `30s` post-snapshot drain deadline (§4.8).

---

## 3. Five-Repository Consumer Inventory

Every consumer across `polyglot-acpd`, `polyglot-client`, `polyglot-mobile`, `polyglot-web`, and `polyglot-server` that currently reads `rawInput`, `rawOutput`, `ToolCall.content`, `ThoughtEntry.text`, `LocalShellEntry.stdout/stderr`, `landedTrace`, or `consolidatedDiffs` is cataloged below.

### 3.1 Summary Matrix

| # | Feature / Consumer | Repos & Key Locations (`origin/main`) | Fields Currently Read | Destination | Notes & Action |
|---|---|---|---|---|---|
| 1 | **Session Portals** (tool-call portals & branch MCP portals) | `client`: `packages/polyglot_ui_kit/.../polyglot_tool_presenter.dart:80-473`, `app/.../tool_call_row.dart:88-98`<br>`mobile`: `lib/ui/widgets/polyglot_session_portal.dart:229-257`, `lib/state/tool_call_normalizer.dart:168-223`<br>`web`: `src/core/c2c/branchHelpers.ts:284-369`<br>`acpd`/`client`/`mobile`/`web`: `ChildCompletionEntry` | `rawInput`, `rawOutput`, `outputText` (for `polyglot_{create,send_to,read,read_session_diffs,branch_fanout,branch_peek,branch_return}`); `ChildCompletionEntry` already structured | **Catalog** (strongly-typed `portal: SessionPortalMeta \| null` & `toolName: string \| null`) | Approved: producer projects `portal` and `toolName` from Polyglot's first-party `acpd-core::mcp` contract so collapsed portals render clickable with 0 detail fetches. `ChildCompletionEntry` unchanged. |
| 2 | **Question Cards** (live pending vs. historical) | `acpd`: `runtime/approval.rs:340-416`, `providers/grok/mod.rs:56-190`<br>`client`: `packages/polyglot_core/.../user_question.dart:117-220`, `app/.../question_prompt_card.dart`<br>`mobile`: `lib/ui/widgets/approval_question_body.dart:20-745`<br>`web`: `src/core/ui/RemoteTranscriptView.tsx:97-180` | `ApprovalRequestedEvent.question` (live); `user_question.dart:154-220` reads `rawInput['questions']` for `ask_question` tool; `extractFromGenUiText` reads `assistant_message.text`. No repo renders historical answered-question cards from `ToolCallEntry`. | **Approval Exception** (`approval.requested` full metadata + page 1 inline) for live pending questions; **On-Demand Detail** for historical `ask_question` tool rows | Align `acpd`'s `ElicitationRequest` JSON with `PendingQuestionPayload` schema and add golden fixture. |
| 3 | **Knowledge Base Cards** (`polyglot_kb_*` & KB UI) | `acpd`: `mcp/extensions.rs:405-746` (schemas only)<br>`client`: `app/lib/knowledge/knowledge_mcp_handler.dart`, `ui/knowledge/*`<br>`mobile`: `lib/knowledge/*`, `lib/ui/chat_screen_knowledge.dart:386`, `room_action_whitelist.dart:74-78`<br>`web`: `src/ext/knowledge/*` | KB cards sync exclusively via `knowledge.*` RPCs (`knowledge-v1.schema.json`). Message peel reads `user_prompt.text` / `assistant_message.text`. No repo renders custom in-transcript KB cards from `rawInput`/`rawOutput`. | **On-Demand Detail** for `polyglot_kb_*` tool payloads; **Catalog** already covers prose & `toolName` | `toolName` on `ToolCallCatalogEntry` lets Mobile `RoomActionWhitelist` keep suppressing `polyglot_kb_*` housekeeping rows without `rawInput`. |
| 4 | **Plan** (`PlanEntry` / `update_plan`) | `acpd`: `state/acp_updates.rs:536-542`<br>`client`: `app/lib/ui/features/plan/plan_tab.dart`, `infra/polyglot_plan_mcp_server.dart`<br>`mobile`: `pda_session_mirror_reducer.dart:134,623`, `pda_mcp_server.dart:480-716` (no UI widget)<br>`web`: `src/core/ui/ContextPanel.tsx:302-314` | Dedicated `session.snapshot.plan` & `plan_replace` delta (`PlanEntry[]`). Zero repos scrape `update_plan` or `TodoWrite` tool calls for plan state. | **Catalog** (`session.snapshot.plan` + `plan_replace`); **On-Demand Detail** for `update_plan` tool I/O | Already cleanly decoupled from `ToolCallEntry`. |
| 5 | **Background Tasks Panel** | `acpd`: `state/semantic.rs:108-193,967-994` (classifies locally from `raw_input`)<br>`client`: `prompt_queue_tray.dart:341`<br>`web`: `Composer.tsx:2244-2260`<br>`mobile`: `lib/ui/widgets/sky_fleet_drawer.dart:202-220,566-575` | `acpd` inspects `raw_input` **in-process** before emitting `BackgroundTaskRecord[]` (`detail <= 80 chars`). Desktop & Web read `backgroundTasks` only. Mobile `SkyFleetDrawerOverlay` currently scans `parentEntries` / child mirror for `(entry.output ?? entry.text)`. | **Catalog** (`backgroundTasks[]` + `BackgroundTaskRecord.detail` + `assistant_message.text`); **On-Demand Detail** for full running tool output | Update Mobile `SkyFleetDrawerOverlay._resolveInlineToolSnippet` to show `BackgroundTaskRecord.detail` / `ToolCallCatalogEntry.title` + `status` instead of scraping `entry.output`. |
| 6 | **Usage Stats** | `acpd`: `state/telemetry.rs`, `state/acp_updates.rs:136-163,620-715`<br>`client`: `usage_widgets.dart`, `telemetry_status_bar.dart`, `turn_stats_footer.dart`<br>`mobile`: `local_session_record.dart`, `pda_session_mirror_reducer.dart:176,505` (compaction flag only)<br>`web`: `ContextPanel.tsx:474-507`, `TranscriptEntryList.tsx:841-842` | `SessionSnapshot.usage` (`SessionUsage`), `usage_update` delta, `AssistantMessageEntry.turnUsage` & `turnDurationMs`. Zero transcript scanning of tool/thought payloads. | **Catalog** (stays in `session.snapshot.usage`, `usage_update`, `AssistantMessageCatalogEntry`) | Zero detail fetches needed. |
| 7a | **Cross-Node `polyglot_read_session` & Search (`session.search` / `polyglot_search_sessions`)** | `acpd`: `runtime/session.rs:1264-1333` (`session.search` in-memory)<br>`client`: `local_api_service.dart:662-889`, `polyglot_db.dart:1374-1565` (FTS5 + `payload_json`)<br>`mobile`: `pda_mcp_session_handlers.dart:303-655,826-936`, `pda_mcp_app_dispatch.dart:573-647` (`_readRemoteSessionFallback`)<br>`server`: `rpc_routing.go:367-380,627-675` (pure relay) | Host-local RPCs execute on the **owning host** against full local DB/`LocalSessionRecord`/`acpd` RAM. Mobile local `polyglot_read_session` currently prefers `mirror.entries` (`:332-343`) and drops `content`/`diffs` (`:826-842`). Mobile `_readRemoteSessionFallback` (for headless `acpd`) falls back to remote `session.entries.page`. | **Host-Local Store** on owning node; **On-Demand Detail** only for `_readRemoteSessionFallback` when caller explicitly passes `includeToolOutput`/`includeThoughts`/`includeDiffs: true` | Fix Mobile local `polyglot_read_session` to always read authoritative `LocalSessionRecord` (not catalog mirror). Default `polyglot_read_session` works from Catalog. |
| 7b | **In-Thread `Ctrl+F` Search** | `client`: `app/lib/ui/features/transcript/transcript_search_bar.dart:25-71` | Searches `user_prompt.text`, `assistant_message.text`, `thought.text`, `tool_call.title` + `locations.path`, `local_shell.{command,stdout,stderr}`, `compaction`, `child_completion`. | **Catalog** (+ locally cached details) for instant client search; owning-node `session.search` RPC for full remote deep search | Must NOT trigger automatic detail fetches on `Ctrl+F`. |
| 8 | **Voice** | `mobile`: `lib/state/pda_controller_voice.dart:119-149,192-285`, `transcript_entry_card.dart:298-407` (absent in `acpd`/`client`/`web`) | Reads **only `entry.text`** of last 6 `user_prompt`/`assistant_message` entries + `header.workspacePath` for STT term biasing, plus `attachments` (`kind: "audio"`). Zero reads of tool calls or thoughts. | **Catalog** (already 100% satisfied) | Zero detail fetches needed. |
| 9a | **Context Handoff / Resume / Provider Switch / Compaction** | `acpd`: `runtime/session.rs:1678-1858`, `runtime/connection.rs:116-195`, `runtime/prompt.rs:3728-4246`<br>`client`: `transcript_models.dart:2370-2500`<br>`mobile`: `local_session_record.dart:222-274` | All execute **on the owning host** against local RAM / SQLite / `LocalSessionRecord`. | **Host-Local Store** (unaffected by relay catalog) | Preserved by the in-process FFI boundary (§2.2). |
| 9b | **Side-Branch `landedTrace` & `session.branch.peek`** | `acpd`: `state/branch_landing.rs:258-291`, `state/branch_lifecycle.rs:902-1010`<br>`client`: `assistant_message_card.dart:213`, `merged_branch_group_card.dart:211`<br>`web`: `TranscriptEntryList.tsx:324-334` | `landedTrace` currently embeds full cloned `ThoughtEntry` & `ToolCallEntry` (with base64 images & `rawOutput`). `session.branch.peek` returns full `TranscriptEntry[]` in `mainlineDelta`/`peerEntries`. | **Catalog** (catalog-form entries inside `landedTrace` & `branch.peek`); **On-Demand Detail** via `target: { kind: "entry", entryId, traceEntryId }` | Plugs side-branch payload leak completely. |
| 10 | **Local Shell (`!cmd`)** | `client`: `local_shell_card.dart`, `transcript_models.dart:335-427`<br>`mobile`: `transcript_entry_card_blocks.dart:19-121`<br>`web`: `TranscriptTracePrimitives.tsx:941-986`, `App.tsx:970-978` | `command`, `workingDirectory`, `exitCode`, `isRunning`, `durationMs`, `stdout`, `stderr`. | **Catalog** (`command`, `workingDirectory`, `exitCode`, `isRunning`, `durationMs`, `details`, `detailTag`); **On-Demand Detail** (`shell_stdout`, `shell_stderr`, pull-refreshed while running & opened) | Prevents multi-MB `!cmd` output from bloating snapshots or deltas. |
| 11 | **Diffs & Touched Files (`ReviewTab`, `ChangesTab`, `@` completion)** | `client`: `transcript_models.dart:2722-2960`, `context_panel.dart:254-281`, `review_tab.dart`, `changes_tab.dart`, `tool_call_row.dart:649-676`<br>`mobile`: `transcript_entry_card.dart:832-956`, `room_action_whitelist.dart:419-471`, `pda_controller_sessions.dart:582`<br>`web`: `TranscriptTracePrimitives.tsx:271-323`, `useC2CRemote.ts:1750-1780` | `ToolCall.content[].diff` (`oldText`/`newText`), `ToolCall.locations`, `rawInput` prior content for deleted files, `SessionSnapshot.consolidatedDiffs`. | **Catalog**: per-tool `changedFiles: [{ path, addedLines, removedLines, isDeleted }]` + lightweight `touchedFiles` (no diff text).<br>**On-Demand Detail**: `diff` (`oldText`/`newText`) via `session.entry.detail.get` (and `session.diffs.read` routed in `polyglot-server` for Desktop ReviewTab). | Remove `consolidatedDiffs` from `SessionSnapshot`. `@` file completion, ChangesTab, badges, and Room Mode file counts work from `changedFiles` with 0 detail fetches. |
| 12 | **Thought Cards, Auto-Expand & TurnGraph** | `client`: `thought_row.dart:180`, `turn_graph_layout.dart:174,276`, `quick_prompt_coordinator.dart:615`<br>`mobile`: `transcript_entry_card.dart:608-709`<br>`web`: `TranscriptTracePrimitives.tsx:340-419`, `turnGraphLayout.ts:97-98` | `ThoughtEntry.text`. | **Catalog**: `startedAt`, `completedAt`, `durationMs`, `details` (`thought` byte size), `detailTag`.<br>**On-Demand Detail**: `thought` text via `detail.get` only when tapped open on remote sessions. | Remote sessions keep thoughts collapsed by default (0 detail requests until tapped). Local Mobile sessions do not traverse network and keep existing Studio auto-expand. TurnGraph shows `Thought · <duration>`. |
| 13 | **Tool-Call Expanded Details & Sub-Presenters** | `client`: `tool_call_row.dart` (`_SearchCallDetails`, `_ScheduleCallDetails`, `_BranchToolCallDetails`, fallback JSON)<br>`mobile`: `room_action_whitelist.dart` (`pu_*`, `polyglot_set_*`), `transcript_entry_card.dart`<br>`web`: `TranscriptTracePrimitives.tsx:516-728` | `rawInput`, `rawOutput`, `content[]`, `commandPreview`. | **Catalog**: `title`, `kind`, `status`, `durationMs`, `changedFiles`, `details`, `detailTag`, `toolName`, `portal`.<br>**On-Demand Detail**: `tool_input`, `tool_output`, `terminal`, `diff`, `image`. | All expanded sub-presenters move cleanly to on-demand detail. `toolName` + `changedFiles` satisfy Room Mode classification (`pu_*`, `polyglot_set_*`). |
| 14 | **Images (Tool-Generated vs. User/Markdown)** | `acpd`: `ContentBlock::Image` stored in RAM `content[]`<br>`client`: `relay_file_stream_uploader.dart`, `hub_relay_service.dart:891-965`<br>`mobile`: `pda_remote_media_cache.dart`, `remote_media_image.dart` (already HTTP!)<br>`web`: `useC2CRemote.ts:2207-2265` (still WS `node.file.read` base64!) | Base64 inside `ToolCall.content[]` & `rawOutput`; file paths in `PromptAttachmentSummary` & Markdown `![alt](path)`. | **Catalog**: `details` carries `{ kind: "image", byteSize, count }` (zero base64).<br>**Detail + HTTP**: `detail.get` returns `ImageAssetRef` -> client fetches raw bytes over `GET /v1/nodes/{nodeId}/files/raw` (`entry_asset` source). | Zero WS JSON base64. Exact base64 duplicates in `rawOutput` replaced with `assetId` ref. Web migrates remote image loading to HTTP `fetch` -> `Blob` URL. Mobile host file stream raised to `64 MiB` with streaming I/O. |
| 15 | **Markdown Export & Copy** | `client`: `transcript_exporter.dart:63-350`<br>`mobile`: `chat_session_actions_sheet.dart:16-117`<br>`web`: `App.tsx:951-1000` | `user_prompt.text`, `assistant_message.text`, `child_completion`; optionally `tool_call` output/diffs, `thought.text`, `local_shell.stdout/stderr`. | **Catalog** by default on remote clients (or explicit user-triggered detail pull if user selects "Include full tool outputs/thoughts"). | Local host exports read local store directly; remote exports never silently bulk-fetch details. |
| 16 | **Cloud Chat Archival (`polyglot-server/ext/chat`)** | `server`: `internal/hub/bound_worker.go:239-346`, `ext/chat/persistence.go:19-64` | Calls `Hub.FetchSessionSnapshot` before stopping a bound cloud worker and persists canonical `TranscriptEntry` JSON into `cloud_entries`. | **Server-side Catalog + Detail Pull before Worker Stop** (§4.8) | Pulls catalog pages + entry details via `session.entry.detail.get` within bounded page/deadline limits before stopping worker; lands BEFORE strict validation and `acpd-daemon.lock.json` bump. |

---

## 4. Wire Protocol Draft

The normative Draft 2020-12 JSON Schema for all new and updated payloads is provided in [`spec/drafts/catalog-detail-protocol.schema.json`](../../spec/drafts/catalog-detail-protocol.schema.json). `HubEnvelope.version` remains `1`.

### 4.1 Opaque `detailTag` and `partGeneration` Tokens

Numeric monotonic counters reset on host restart, allowing a newly restarted running entry to collide with an older client cache tag and trigger false `notModified: true` hits or corrupted partial continuations. Therefore, both entry-level tags and part-level generations are **opaque non-empty strings** (zero DB schema change required):

- **`detailTag` (entry-level cache & change token):**
  - **Settled / completed entries** (`status` in `completed | failed`, finalized `thought`, `local_shell` with `isRunning == false`): deterministic content digest over canonical entry detail bytes (e.g. `"sha256:<16-hex>"`, or `"empty"` when `details` is empty). Computed lazily on read and cached in RAM while resident — **stable across host restarts**, so client local caches still get `notModified: true` after a host reboot!
  - **Running / mutable entries** (`status` in `pending | in_progress`, open `thought`, `local_shell` with `isRunning == true`): `"live:<bootId>:<monotonicSeq>"`, where `<bootId>` is a fresh random 128-bit hex/base64url token generated once per host process startup and `<monotonicSeq>` increments on every detail mutation. Guaranteed never to collide across restarts.
- **`partGeneration` (per-part prefix-stability token inside `DetailPageCursor` and `DetailPageItem`):**
  - **Settled parts:** deterministic digest (e.g. `"sha256:<16-hex>"`).
  - **Running parts:** `"live:<bootId>:<partGenCounter>"`.
    - Stays **unchanged** when an update strictly appends to the existing byte prefix (e.g., `_meta.terminal_output_delta`, streaming `thought`, `local_shell` stdout/stderr append, or prefix-preserving `tool_output`).
    - **Increments** whenever upstream ACP performs a non-prefix-preserving full replacement of that part (`content[]`, `rawOutput`, `diff`) or changes the part's kind/identity.

### 4.2 Catalog Entry Model (`CatalogEntry`)

Every catalog entry requires:
- `type`: closed discriminator (`user_prompt | assistant_message | tool_call | thought | local_shell | provider_handoff | compaction | child_completion`)
- `id`: unique entry ID (`string`, minLength 1)
- `seq`: deterministic 0-based monotonic entry index in the session (`integer >= 0`)
- `timestamp`: UTC RFC 3339 timestamp

#### Key Per-Type Catalog Contracts (`additionalProperties: false`)

1. **`ToolCallCatalogEntry` (`type: "tool_call"`)** — strictly forbids `rawInput`, `rawOutput`, `content`, `diffs`, `locations`:
   - Required: `type`, `id`, `seq`, `timestamp`, `toolCallId`, `title`, `kind` (`ToolCallKind` enum), `status` (`ToolCallStatus`), `durationMs` (`integer | null`), `changedFiles` (`ToolFileChangeSummary[]`, required, `[]` when none), `details` (`DetailPartSummary[]`, required, `[]` when none), `detailTag` (`string`, minLength 1).
   - Optional typed metadata: `agentId`, `toolName` (`string | null`), `portal` (`SessionPortalMeta | null`), `branchId`, `detached`, `detachedAtEpoch`.
   - `ToolFileChangeSummary`: required `{ path: string, addedLines: integer, removedLines: integer, isDeleted: boolean }`.
   - `DetailPartSummary`: required `{ kind: DetailKind, byteSize: integer, count: integer }`, where `DetailKind` is `tool_input | tool_output | diff | terminal | thought | shell_stdout | shell_stderr | image`.
   - `SessionPortalMeta`: strongly-typed navigation payload `{ action, outcome, targetSessionId, targetNodeId, targetNodeName, targetTitle, branchId, branches, diffCount }` projected by the owning Node from `acpd-core::mcp` contracts.

2. **`ThoughtCatalogEntry` (`type: "thought"`)** — strictly forbids `text`:
   - Required: `type`, `id`, `seq`, `timestamp`, `startedAt`, `completedAt` (`date-time | null`), `durationMs` (`integer | null`), `details` (`DetailPartSummary[]`, containing `{ kind: "thought", byteSize, count: 1 }` when non-empty), `detailTag` (`string`, minLength 1).

3. **`LocalShellCatalogEntry` (`type: "local_shell"`)** — strictly forbids `stdout`, `stderr`:
   - Required: `type`, `id`, `seq`, `timestamp`, `command`, `workingDirectory`, `exitCode` (`integer | null`), `isRunning` (`boolean`), `durationMs` (`integer | null`), `sharedWithAgent` (`boolean`), `contextDelivered` (`boolean`), `details` (`DetailPartSummary[]` for `shell_stdout` / `shell_stderr`), `detailTag` (`string`, minLength 1).

4. **`UserPromptCatalogEntry` (`type: "user_prompt"`) & `AssistantMessageCatalogEntry` (`type: "assistant_message"`)**:
   - Required: `text` (`string`) and `textSlice` (`TextByteSlice`: `{ offsetBytes, lengthBytes, totalBytes, isComplete }`).
   - `AssistantMessageCatalogEntry.landedTrace`: `Array<ThoughtCatalogEntry | ToolCallCatalogEntry>` (catalog-form ONLY; each item's detail is fetched via `target: { kind: "entry", entryId, traceEntryId }`).
   - `UserPromptCatalogEntry.attachments`: `PromptAttachmentSummary[]` (never carries `bytesBase64`).

5. **`ProviderHandoffCatalogEntry`, `CompactionCatalogEntry`, `ChildCompletionCatalogEntry`**:
   - Carry required `seq`; `CompactionCatalogEntry` (`summary`) and `ChildCompletionCatalogEntry` (`summary`) include `summarySlice: TextByteSlice | null` so abnormally large summaries also obey the 256 KiB rule without truncation.

### 4.3 Unified 256 KiB Envelope-Inclusive Pagination & Connection-Wide Single-Flight

Constant: `MAX_WIRE_PAGE_BYTES = 262_144` (`256 KiB`), measured as the exact `UTF-8` byte length of the serialized outer `HubEnvelope` JSON (non-HTML-escaped).

#### Reverse Catalog Pagination (`session.snapshot` & `session.entries.page`)

- **Cursor (`CatalogPageCursor`):** `{ "entrySeq": integer >= 0, "textEndByte": integer >= 0 | null }`.
  - When `textEndByte == null`, `entrySeq` is the exclusive upper bound (`pack entrySeq - 1` and older).
  - When `textEndByte != null`, packing resumes backward inside `entrySeq`'s prose `text` ending at exclusive UTF-8 byte `textEndByte`.
- **Packing Algorithm (newest-to-oldest):**
  1. Serialize the outer envelope shell (metadata + empty `entries: []` + worst-case cursor placeholder) and measure exact `baseBytes`.
  2. Iterate backward from starting `(entrySeq, textEndByte)`:
     - Measure exact serialized UTF-8 bytes of appending candidate catalog entry `E`.
     - If `currentBytes + entryBytes <= MAX_WIRE_PAGE_BYTES`: prepend `E` to page and advance to `entrySeq - 1`.
     - Else if `entries` is **non-empty**: stop packing; emit `hasMoreBefore = true`, `nextBeforeCursor = { entrySeq: E.seq + 1, textEndByte: null }`.
     - Else (`entries` is **empty**, meaning single entry `E` alone exceeds remaining budget):
       - For prose entries (`user_prompt`, `assistant_message`, `compaction`, `child_completion`): compute remaining text byte budget, binary-search/scan backward from `endByte` to the largest UTF-8 scalar boundary (`char` boundary) whose JSON-escaped UTF-8 length fits `<= budget`. Emit slice `[startByte..endByte)` with `textSlice = { offsetBytes: startByte, lengthBytes: endByte - startByte, totalBytes, isComplete: false }`.
       - Set `nextBeforeCursor = (startByte > 0) ? { entrySeq: E.seq, textEndByte: startByte } : ((E.seq > 0) ? { entrySeq: E.seq, textEndByte: null } : null)` and `hasMoreBefore = nextBeforeCursor != null`.
       - *(Snapshot metadata overflow guard: if non-entry `SessionSnapshot` metadata leaves less than `MIN_ENTRY_BUDGET_BYTES = 16 KiB`, `session.snapshot` emits `entries: []`, `hasMoreBefore = totalEntryCount > 0`, `nextBeforeCursor = { entrySeq: totalEntryCount, textEndByte: null }`, and the client fetches the first catalog page via `session.entries.page`.)*
- **Client Reassembly Invariant:**
  - Clients key entries by `entry.id` and merge non-overlapping `(offsetBytes -> textChunk)` segments in ascending `offsetBytes` order whenever `textSlice.isComplete == false` (never dropping continuation slices via naive `entry.id` deduplication!).
  - When segments cover `[0..totalBytes)`, the entry is complete with zero lost or duplicated bytes.

#### Connection-Wide Single-Flight Page Scheduler

- **Client side (`polyglot_core` `HubClientTransport` and `polyglot-web` `HubSocket`):**
  - Maintain a **single connection-wide in-flight page gate** (max concurrency = `1` across ALL sessions on that WebSocket connection) governing:
    1. `session.subscribe` calls that expect a full `session.snapshot` (reconnect catch-up / fresh open),
    2. `session.entries.page` catalog pagination, and
    3. `session.entry.detail.get` (both entry details and oversized approval details).
  - **Priority order in the connection-wide queue** (strictly prevents noisy running cards or background reconnects from starving interactive user actions):
    1. Active-session `session.subscribe` / pending approval detail page
    2. Explicit user-initiated `session.entry.detail.get` (initial open or manual "Load more") and active-session `session.entries.page`
    3. Open running-card pull refresh triggered by `detailTag` change
    4. Background / non-active session reconnect `session.subscribe`
  - **Slot Release Invariant & Per-Page Deadline (`PER_PAGE_DEADLINE = 15s`):**
    - The single-flight slot is bound to the active request's unique envelope `id` (`correlationId`) and MUST be released **exactly once** (idempotent release guard) when **any** of the following occurs:
      1. Receiving a matching result frame (`correlationId` matches the active request ID),
      2. Receiving a matching `error` frame (`correlationId` matches the active request ID),
      3. Exceeding the per-page deadline **`PER_PAGE_DEADLINE = 15s`**,
      4. WebSocket connection disconnect, or
      5. Target session closed or unsubscribed (cancels the active slot if it belongs to that session and purges queued entries for that session).
    - **No auto-retry on deadline:** When `PER_PAGE_DEADLINE` expires, the scheduler releases the slot so other sessions proceed immediately, fails that single request with a client-local timeout state, MUST NOT auto-retry, and surfaces a manual retry action in the UI.
    - **Late-response isolation:** Any response or error arriving after release whose `correlationId` / request ID does not match the currently active in-flight request MUST be discarded silently and MUST NEVER release the next request's slot.
    - **Deadline derivation (`15s`):** One maximum page (`256 KiB = 2,097,152 bits`) takes `~2.10 s` to serialize over a single `1 Mbps` link. Across a worst-case symmetric `1 Mbps` two-hop relay (`Node -> Hub -> Client`, `~4.2 s`), plus queueing behind one preceding `256 KiB` page on the Node's single-lane writer (`~2.1 s`), plus request RTT, local storage read/UTF-8 slicing, and mobile jitter (`~1–2 s`), a healthy slow page completes in `~7.3–8.3 s`. Setting `PER_PAGE_DEADLINE = 15s` provides a ~2× margin against false timeouts on slow links while remaining strictly below the `25s` Hub Ping interval so a dropped response unblocks all other sessions promptly.
- **Node host side (`RelayHostHandler`, `PdaRelayHostBridge`, `acpd-daemon`):**
  - Serialize outbound `256 KiB` page/snapshot frames through a single-lane page writer that completes one frame write and yields to higher-priority control frames (Ping/Pong, `approval.requested`, `approval.decide`) before starting the next page frame, protecting the Node's single WS connection even when two separate remote clients query the same Node simultaneously.

#### Request & Response (`session.entries.page` -> `session.entries.page.result`)

- **Request (`SessionEntriesPageRequest`):** required `nodeId`, `sessionId`, `beforeCursor` (`CatalogPageCursor | null`); optional `maxEntries` (`1..200`, default `80`; `256 KiB` byte budget is always the hard ceiling).
- **Response (`SessionEntriesPageResult`):** required `sessionId`, `entries: CatalogEntry[]` (oldest-to-newest), `totalEntryCount`, `hasMoreBefore`, `nextBeforeCursor`.

### 4.4 Catalog `session.snapshot`, `session.delta`, and Running-Entry Throttling

- **`CatalogSessionSnapshot` changes:**
  - Required pagination fields: `entries: CatalogEntry[]`, `totalEntryCount`, `hasMoreBefore`, `nextBeforeCursor: CatalogPageCursor | null`.
  - **Pending approvals decoupled from snapshot payload size:** Carries `pendingApprovalIds: string[]` (compact IDs only); Node/Hub immediately delivers each active pending approval as its own `<= 256 KiB` `approval.requested` frame alongside `session.snapshot` (matching existing `UpToDate`/`Replay` and Hub subscribe replay behavior). This guarantees multiple concurrent approvals can never overflow `session.snapshot`.
  - **Removed:** `consolidatedDiffs` (replaced by per-tool `changedFiles` + lightweight `touchedFiles` without diff text).
  - **Tightened:** `QueuedPromptItem.attachments` on wire MUST use `PromptAttachmentSummary` (no `bytesBase64`).
- **`CatalogSessionDelta` (`CatalogDeltaOp`) changes:**
  - `entry_append`: `entry: CatalogEntry`. If a single newly appended prose entry exceeds `256 KiB`, split into initial `entry_append` + sequential `text_append` deltas, each `<= 256 KiB`.
  - `text_append`: `field` restricted to `"text"` on `user_prompt` / `assistant_message` ONLY (removed `"stdout"` and `"stderr"`).
  - `tool_call_patch`: **catalog fields only** — required `op`, `entryId`, `toolCallId`, `detailTag`; optional `title`, `kind`, `status`, `durationMs`, `changedFiles`, `details`, `toolName`, `portal`. Strictly **forbids** `rawInput`, `rawOutput`, `content`, `locations`, `terminalOutputDelta`, `terminalMetaId`, `terminalExitCode`.
  - `thought_patch` *(new)*: required `op: "thought_patch"`, `entryId`, `details`, `detailTag`; optional `completedAt`, `durationMs`. Never carries `text`.
  - `local_shell_patch` *(new)*: required `op: "local_shell_patch"`, `entryId`, `details`, `detailTag`; optional `exitCode`, `isRunning`, `durationMs`. Never carries `stdout`/`stderr`.
  - `entry_update`: `entry: CatalogEntry`.
- **Per-Session Wire Sequence Numbering & Snapshot Ordering:**
  - The owning Node's wire projector maintains a monotonic per-session wire sequence space (`wireSeq`) on each peer connection, shared by `session.snapshot.seq` and every emitted `session.delta.seq`:
    1. Every emitted `session.delta` frame (including coalesced throttle flushes and every individual frame produced by splitting an oversized delta across `<= 256 KiB` frames) increments `wireSeq` by exactly `1` (`wireSeq = lastWireSeq + 1`).
    2. Suppressed running-entry throttle updates and host-only `affinities_replace` deltas emit zero wire frames and do **not** advance `wireSeq`, guaranteeing zero sequence gaps, duplicates, or out-of-order emissions for strict `seq == last + 1` receivers (`polyglot_core` `SessionSyncTracker` and Hub `deltaRing`).
    3. The first baseline `session.snapshot` emitted for a session on a peer connection adopts `wireSeq = max(lastWireSeq, engineSeq)` and establishes the session's wire baseline. Subsequent correlated unicast `session.snapshot` replies on that same connection (e.g., late-joining subscriber or Hub archival pull) stamp the existing `currentWireSeq` without jumping to a drifted `engineSeq`, clearing the wire replay ring, or wiping active `pending_dirty` throttle markers—preventing sequence gaps or lost updates for already-subscribed clients sharing the Hub↔Node WebSocket. Uncorrelated broadcast snapshots reset the replay ring and clear stale throttle markers while keeping `currentWireSeq` monotonic.
    4. **Per-session snapshot-before-delta ordering:** The Node's outbound writer guarantees that any queued `session.snapshot` for session `S` is written to the wire strictly **before** any subsequent `session.delta` for session `S`, without blocking Ping/Pong, `approval.*` frames, or other sessions' deltas, while maintaining bounded backpressure (`MAX_SCHEDULER_BUFFERED_FRAMES = 256`).
    5. **Reconnect & node-restart cursor handling (`session.subscribe(fromSeq)`):** On the same peer connection, if `fromSeq` matches `currentWireSeq` or falls contiguously inside the connection's bounded wire delta ring, the Node answers `up_to_date` or replays the exact wire-sequenced `CatalogSessionDelta` frames (any pending `250 ms` throttled update continues to flush on its normal timer onto the wire for all subscribers without creating discarded sequence numbers). After a WebSocket reconnect (new peer connection), a daemon restart, or a ring gap (`fromSeq` older than the ring or `> currentWireSeq`), the Node ignores the stale `fromSeq` and emits a full `session.snapshot` carrying the current `wireSeq`, resetting the requesting client's cursor cleanly with zero false `up_to_date` hits.
    6. **Engine-to-wire gap & stale-snapshot visibility:** Wire renumbering MUST NEVER smooth over a dropped engine delta (e.g., `broadcast::RecvError::Lagged`) or a stale snapshot whose content predates an already-forwarded delta into a contiguous wire sequence. `AcpdEngine` builds and emits `session.snapshot` under the same `sessions` lock as `session.delta` to preserve causal order at the source, and the wire projector tracks per-session `lastEngineSeq` (advancing it across `affinities_replace` and throttled deltas too): whenever an engine delta arrives with `delta.seq != lastEngineSeq + 1`, a snapshot arrives with `snapshot.seq < lastEngineSeq`, or a correlated unicast snapshot jumps past unseen engine deltas on a shared baseline, the projector clears the wire replay ring and burns one `wireSeq` before the next emitted delta so strict `seq == last + 1` receivers detect the gap and recover via standard `session.subscribe` resync.
- **Running-Entry `detailTag` Throttle (`250 ms` coalescing window):**
  - While an entry is running (`tool_call` in `pending | in_progress`, open `thought`, or `local_shell` with `isRunning == true`), pure detail-growth updates (`details` byte counts + `detailTag` changes) are coalesced per entry on the owning Node **before** cloning or hashing entry payloads (recording only a lightweight `(sessionId, entryId, dueAt)` dirty marker in `O(1)` time) and projected/emitted at most **once every `250 ms` (`4 Hz`)**.
  - **Immediate `0 ms` bypass flush** MUST occur on any lifecycle/semantic transition: `status` change (`pending -> in_progress -> completed | failed`), `isRunning: true -> false`, `completedAt` set, `exitCode` set, `changedFiles` changed, or `portal` changed.
  - **Rationale:**
    1. `assistant_message` prose keeps the existing `16 ms` coalescing window for silky text streaming, whereas noisy tool logs (e.g. `cargo test`) can emit dozens of chunks per second. Without throttling, unopened clients would receive ~60 useless `tool_call_patch` frames/s and opened clients would spin continuous detail fetches.
    2. `250 ms` matches 1–2 mobile RTTs (40–120 ms) while still feeling visibly live (~4 refreshes/s) to a human watching an expanded terminal/tool output.
    3. Unopened catalog overhead drops ~15× to `< 1 KiB/s` during bursty tool runs, and `0 ms` transition flush ensures the final settled output is pulled immediately with zero stale tail.

### 4.5 On-Demand Detail Pull (`session.entry.detail.get` -> `session.entry.detail.result`) & Running-Card Refresh

This single RPC handles **completed entries**, **live running entries**, **nested `landedTrace` entries**, and **oversized pending approval details**:

- **Request (`SessionEntryDetailGetRequest`):**
  ```json
  {
    "nodeId": "node-example-01",
    "sessionId": "sess-example-001",
    "target": {
      "kind": "entry",
      "entryId": "ent-tc-001",
      "traceEntryId": null
    },
    "kinds": null,
    "cursor": {
      "partIndex": 0,
      "partGeneration": "live:8f3a2c10:1",
      "byteOffset": 4096
    },
    "ifNoneMatchTag": null
  }
  ```
  - `target` discriminated union:
    - `{ "kind": "entry", "entryId": "...", "traceEntryId": null | "..." }` (transcript entry or nested `landedTrace` item)
    - `{ "kind": "approval", "approvalId": "..." }` (page 2+ of an oversized pending approval, even if no transcript entry exists yet)
  - `kinds`: optional `DetailKind[]` filter (`null` = all parts in deterministic order: `tool_input` -> `terminal` -> `diff` -> `tool_output` -> `image` for `tool_call`; `thought` for `thought`; `shell_stdout` -> `shell_stderr` for `local_shell`).
  - `cursor` (`DetailPageCursor | null`): `{ partIndex: int >= 0, partGeneration: string, byteOffset: int >= 0 }` (`null` starts from `(partIndex: 0, byteOffset: 0)`).
  - `ifNoneMatchTag`: optional opaque string (`detailTag`); if unchanged, Node replies immediately with `{ notModified: true, resetToStart: false, items: [], hasMore: false, nextCursor: null }`.
- **Response (`SessionEntryDetailResult`, strictly `<= 256 KiB` including envelope):**
  - Required: `sessionId`, `target`, `detailTag`, `notModified`, `resetToStart`, `items: DetailPageItem[]`, `hasMore`, `nextCursor: DetailPageCursor | null`.
  - **Prefix-continuation vs. Full-replacement semantics (`partGeneration`):**
    1. **Prefix preserved (`cursor.partGeneration == currentPart.partGeneration` and `cursor.byteOffset <= currentPart.totalBytes`):** Node returns strictly the new bytes `[cursor.byteOffset .. end)` with `replaced: false` and `resetToStart: false`. Client appends to its local part buffer.
    2. **Part replaced (`cursor.partGeneration != currentPart.partGeneration` at the same `partIndex`):** Node **does not error** — it immediately serves from `byteOffset: 0` of the new part (`slice.offsetBytes == 0`), setting `replaced: true` on that `DetailPageItem` (and the new `partGeneration`). Client replaces its local buffer for that part in a single RTT.
    3. **Part list restructured (`cursor.partIndex >= parts.len()` or part kind changed at `partIndex`):** Node resets to `(partIndex: 0, byteOffset: 0)` with `resetToStart: true` on `SessionEntryDetailResult`. Client discards stale partial state for this entry and renders the returned page 0 cleanly.
- **Typed `DetailPageItem` variants (`kind`):**
  - `tool_input`: `{ kind: "tool_input", partIndex, partGeneration, replaced, encoding: "json"|"text", data, slice: TextByteSlice }`.
  - `tool_output`: `{ kind: "tool_output", partIndex, partGeneration, replaced, origin: "raw_output"|"content_text", encoding: "json"|"text", data, slice: TextByteSlice }`. `origin` distinguishes `ToolCall.rawOutput` from `ToolCall.content[]` text/resource blocks so archival and clients preserve source placement losslessly. Exact base64 strings inside `rawOutput` that byte-match a `content[]` `ContentBlock::Image` are replaced on projection with `{"$polyglotAssetRef":"<assetId>"}`.
  - `terminal`: `{ kind, partIndex, partGeneration, replaced, terminalId, command, exitCode, output, slice: TextByteSlice }`.
  - `diff`: `{ kind, partIndex, partGeneration, replaced, path, isDeleted, addedLines, removedLines, oldText, newText, slice: DiffTextSlice }` (`DiffTextSlice` tracks `section: "old"|"new"`, `offsetBytes`, `lengthBytes`, `totalOldBytes`, `totalNewBytes`, `isComplete`).
  - `thought`: `{ kind, partIndex, partGeneration, replaced, text, slice: TextByteSlice }`.
  - `shell_stdout` / `shell_stderr`: `{ kind, partIndex, partGeneration, replaced, data, slice: TextByteSlice }`.
  - `image` (`ImageAssetRef` — **zero base64**): `{ kind: "image", partIndex, partGeneration, replaced, assetId, mimeType, byteSize, width, height, sha256, source: EntryAssetSource }`.
- **Client Live Pull State Machine (Running Entries Only):**
  - When a user expands a running entry:
    1. Client fetches from `cursor: null` (or from cached tail cursor if reopening an already-cached entry whose `detailTag` changed).
    2. While the card remains expanded AND the entry is not yet settled:
       - Whenever a catalog `session.delta` updates this entry's `detailTag` to a value different from `lastFetchedDetailTag`:
         - If no request is in flight for this card, enqueue a `session.entry.detail.get` (priority 3 in the connection-wide scheduler) using the card's last `(partIndex, partGeneration, byteOffset)` cursor.
         - If a request IS already in flight for this card, set `pendingRefresh = true` (coalescing any number of tag updates during the flight into at most **1** follow-up fetch upon completion).
       - If the response returns `replaced: true` or `resetToStart: true`, update the local buffer to page 0 of the new content; do NOT auto-loop additional pages if `hasMore == true` (wait for user to scroll/tap "Load more").
    3. The instant the user **collapses the card**, **leaves the session**, or **WebSocket disconnects**: clear `openCardPullState` and drop any queued refresh. Reconnect **never** auto-resumes open cards (Rule 4).

### 4.6 Images via Existing HTTP Byte Channel (Zero Base64 Over WebSocket)

Reuse `polyglot-server`'s existing zero-buffer reverse-pull HTTP pipe (`GET /v1/nodes/{nodeId}/files/raw` -> WS `node.file.stream.pull` -> Node `PUT /v1/nodes/{nodeId}/file-streams/{streamId}`, `internal/hub/file_stream.go:20-557`):

- **Extend `GET /v1/nodes/{nodeId}/files/raw`** to accept either workspace file query (`path`, optional `workspacePath`) OR entry-bound asset query (`sessionId`, `entryId`, optional `traceEntryId`, `assetId`, optional `maxWidth`, `If-None-Match`).
- **Extend `node.file.stream.pull` payload** with a typed `source` union:
  - `{ kind: "path", path, workspacePath }` (existing disk files inside `allowedRoots` — user attachments and Markdown images)
  - `{ kind: "entry_asset", sessionId, entryId, traceEntryId, assetId }` (reads the entry from RAM / SQLite / `LocalSessionRecord` on the owning Node, decodes base64 incrementally in `64 KiB` streaming chunks directly into the HTTP `PUT` request stream without allocating a full decoded copy, verifies `ETag`/`If-None-Match`, optionally downscales if `maxWidth` requested).
- **Streaming I/O & `64 MiB` Alignment:**
  - Desktop (`RelayFileStreamUploader`), Mobile (`PdaRelayHostBridge`), and `acpd-daemon` all align their file stream cap with `polyglot-server` (`MaxFileStreamBytes = 64 MiB`).
  - Disk `path` streams MUST use streaming `file.openRead()` -> chunked HTTP `PUT` (never `readAsBytes()` into RAM!).
  - `entry_asset` streams MUST use incremental chunked base64 decoding into the HTTP stream (never allocating a second full decoded `Uint8List`). *(Note: for legacy Mobile `<sessionId>.json` files, loading the JSON document itself still touches RAM proportional to the JSON file size, while chunked decode prevents doubling peak memory; true constant-memory `64 MiB` streaming applies to all on-disk `path` streams.)*
- **Client fetching:**
  - Desktop & Mobile: reuse `HubRelayClient` HTTP byte stream + `PdaRemoteMediaCache` (keyed by `sha256` / `ETag`).
  - Web: migrate remote image loading from WS `node.file.read` base64 to `fetch(url, { headers: { Authorization: "Bearer ..." } })` -> `Blob` -> `URL.createObjectURL(blob)` (revoked on unmount/eviction).

### 4.7 Pending Approvals & Oversized Approval Pagination (Rule 6)

- Every pending approval (`permission`, `question`, `cross_session_dispatch`) is delivered in its own **`approval.requested`** frame strictly bounded to **`<= 256 KiB`** (including outer envelope):
  - Always carries full decision metadata inline: `approvalId`, `sessionId`, `branchId`, `kind`, `receivedAt`, `expiresAt`, plus:
    - `permission`: `toolCallId`, `toolName`, `title`, `kind`, `commandPreview`, `options` (full option list), plus `inlineDetail` (first page of `DetailPageItem[]`, e.g., tool arguments/diff), `hasMoreDetail: boolean`, `nextDetailCursor: DetailPageCursor | null`, `totalDetailBytes: integer`.
    - `question`: unified `PendingQuestionPayload` (full `questions[]`, options, and companion free-text note metadata `noteFieldId` / `otherSentinelValue` / `isSecret` projected from `_meta.codex.role == "user_note"` and `__other` / `_other` / `_note` companion schema properties strictly at the `acpd-daemon` network boundary; in-process `acpd-ffi` keeps raw `ElicitationRequest` JSON per §2.2).
    - `cross_session_dispatch`: full target metadata, delegation chain, and first page of `prompt` (`promptSlice: TextByteSlice`, `hasMoreDetail`, `nextDetailCursor`).
- **Oversized Approval Handling (`hasMoreDetail == true`):**
  1. **Decision controls remain immediately enabled:** Approve, Reject, and existing swipe-left Allow All MUST be clickable/usable immediately without forcing the user to paginate remaining detail pages first.
  2. **Explicit partial-content indicator:** Whenever `hasMoreDetail == true`, the UI MUST display a clear banner/badge (`"Content partially shown"`) alongside a `"Load more"` control.
  3. **On-demand continuation:** When the user expands/scrolls for more approval detail, the client calls `session.entry.detail.get` with `target: { kind: "approval", approvalId }` and `cursor: nextDetailCursor`, using the exact same `256 KiB` pager and connection-wide single-flight scheduler.
  4. **Snapshot decoupling:** `CatalogSessionSnapshot` carries `pendingApprovalIds: string[]`; whenever a session has active approvals on subscribe, the owning Node / Hub immediately emits each `approval.requested` frame alongside `session.snapshot`.

### 4.8 Cloud Worker Archival (`polyglot-server/ext/chat`)

`polyglot-server/ext/chat` persists cloud worker sessions into `cloud_entries` SQLite (`ext/chat/persistence.go:19-64`, schema 1:1 isomorphic with Desktop `transcript_entries.payload_json`) before tearing down a bound cloud worker (`acpd-daemon`).

Under catalog/detail separation, worker teardown archival MUST preserve full entry details using the exact same pagination protocol (zero DB schema change):

1. **Archive Drain Procedure (before `worker.Stop`):**
   - Pull all unarchived catalog entries via `FetchSessionSnapshot` + reverse `session.entries.page` (using connection-wide single-flight).
   - For every catalog entry with non-empty `details` (including nested `landedTrace` items), paginate `session.entry.detail.get` until `hasMore == false` and reassemble complete `TranscriptEntry` JSON (`rawInput`, `rawOutput`, `content`, `thought.text`, `local_shell.stdout/stderr`) into `cloud_entries.payload_json`.
   - For `image` `ImageAssetRef` items within archival byte caps, stream raw bytes via `node.file.stream.pull` (`entry_asset`) to reconstruct `ContentBlock::Image`. Images exceeding the per-image inline cap (`4 MiB`) intentionally retain their `image_asset_ref` without marking the entry incomplete; images within caps that fail to stream or exceed the per-drain total image budget retain `image_asset_ref` AND mark the entry incomplete.
2. **Hard Budgets & Partial-Failure Handling (Zero Worker-Teardown Hangs):**
   - `ARCHIVE_INITIAL_SNAPSHOT_TIMEOUT = 4s` (applied strictly to the initial `FetchSessionSnapshot` RPC so an unresponsive legacy daemon fails fast during session switching without waiting `30s`; the `30s` drain deadline starts only after the initial snapshot arrives and pagination begins)
   - `MAX_ARCHIVE_DETAIL_PAGES_PER_ENTRY = 32` (~8 MiB per entry)
   - `MAX_ARCHIVE_TOTAL_PAGES = 256` (~64 MiB total detail drain per teardown)
   - `MAX_ARCHIVE_INLINE_IMAGE_BYTES = 4 MiB` (per-image binary ceiling)
   - `MAX_ARCHIVE_TOTAL_IMAGE_BYTES = 16 MiB` raw (`~21.3 MiB` base64 JSON) across an entire archival drain — sized alongside the `~64 MiB` total detail ceiling for a small-RAM Hub host where raw bytes + base64 expansion + JSON marshaling create ~2.5–3× transient heap (`~45–50 MiB` peak per drain), allowing up to 4 max-size `4 MiB` images or ~16 typical screenshots while keeping concurrent teardowns safely away from OOM
   - `ARCHIVE_DRAIN_DEADLINE = 30s` (wall-clock cap for catalog/detail pagination after the initial snapshot succeeds)
   - **When any cap, deadline, decode error, slice gap, missing cursor, or within-cap image failure occurs (or worker disconnects mid-drain):**
     1. Commit all catalog entries and all detail pages successfully retrieved so far (never discard the session).
     2. Annotate each affected entry inside its persisted `payload_json` with explicit archival metadata (`archiveIncomplete: true`, `archiveIncompleteReason: "page_limit_exceeded" | "deadline_exceeded" | "worker_disconnected" | "prose_slice_incomplete" | "missing_page_cursor" | "malformed_entry" | "image_fetch_failed" | "image_budget_exceeded"`, preserving the catalog's `details` summary & original `byteSize`). Specifically, any prose/summary slice failing to contiguously cover `[0, totalBytes)`, any `hasMoreBefore == true` with `nextBeforeCursor == null` (or detail `hasMore == true` with `nextCursor == null`), any entry skipped on JSON decode failure, any within-cap image fetch failure, or total image budget exhaustion MUST set `archiveIncomplete: true` even when no pagination abort occurred.
     3. Emit a structured `slog.Warn` event with counts and reason for operator visibility.
     4. Proceed with stopping the worker so cloud compute resources never leak.
3. **Transitional Legacy Archival (`PR S1` -> `PR S2`, Deleted in `PR S2`):** Between `PR S1` deployment and `PR S2` (`acpd-daemon.lock.json` bump + strict validation), existing cloud workers still run the pre-ADR `acpd-daemon` and return complete inline entries without catalog `details` / `detailTag` fields. During that window, `ext/chat` MUST persist returned legacy full entries **verbatim** into `cloud_entries` without dropping any fields and without falsely setting `archiveIncomplete: true`. This transitional branch MUST be deleted in `PR S2` when `acpd-daemon.lock.json` is bumped and strict Hub validation is enabled.
4. **Rollout Gate:** `ext/chat` archival drain (`PR S1`) MUST land in `polyglot-server` **before** bumping `acpd-daemon.lock.json` and enabling Hub strict catalog validation (`PR S2`).

### 4.9 Error Codes

| `ErrorPayload.code` | `retryable` | When Emitted | Required Client Behavior |
|---|---|---|---|
| `invalid_payload` | `false` | Missing required catalog/detail field, unknown field, or forbidden legacy heavy field (`rawInput`/`rawOutput`/`content`/`consolidatedDiffs`) | Fail fast; surface upgrade notice; do not retry |
| `entry_not_found` | `false` | Requested `target` (`entryId[, traceEntryId]` or `approvalId`) does not exist on Node | Show "Unavailable" in detail panel; stop |
| `detail_not_available` | `false` | Target or requested `kinds` has no detail payload | Render empty detail state; stop |
| `invalid_cursor` | `false` | Malformed, out-of-range, or non-UTF-8-boundary cursor | Stop pagination; offer manual reload |
| `asset_not_found` | `false` | Requested `entry_asset` `(sessionId, entryId, assetId)` missing | Render broken-image placeholder; stop |
| `asset_too_large` | `false` | Asset exceeds HTTP byte channel max (`64 MiB`) | Render size-exceeded notice; stop |
| `payload_too_large` | `false` | Defensive Edge guard if an outbound frame ever exceeded `256 KiB` | Stop; log bug; never auto-retry same request |
| `session_not_found` | `false` | Target `sessionId` unknown on Node | Stop |
| `node_offline` | `true` | Target Node disconnected during RPC | Show offline state; retry only on manual user action |
| `forbidden` | `false` | Cross-tenant or unauthorized node/session access | Stop |
| `unsupported_type` | `false` | Hub/Node does not recognize message type | Surface upgrade notice; do not retry |

*(Note: non-prefix part replacements are handled inline in 1 RTT via `partGeneration` + `replaced: true` / `resetToStart: true` rather than returning an error code, and pull-driven refresh requires no server-side detail subscription state or limit code.)*

### 4.10 Single-Writer Ownership Matrix (`AGENTS.md §1`)

| Field / Surface | Authoritative Writer | Read-Only Peers |
|---|---|---|
| `CatalogEntry.{seq, textSlice, details, detailTag, changedFiles, portal, toolName}` | Owning Node Relay Projector (`RelayHostHandler` / `PdaRelayHostBridge` / `acpd-daemon`) | Hub, Remote Clients |
| `SessionEntriesPageResult.{hasMoreBefore, nextBeforeCursor, totalEntryCount}` | Owning Node Relay Projector | Hub, Remote Clients |
| `SessionEntryDetailResult.{detailTag, resetToStart, items, hasMore, nextCursor}` & `partGeneration` | Owning Node Relay Projector | Hub, Remote Clients |
| `ApprovalRequestedEvent` (`inlineDetail`, `hasMoreDetail`, `nextDetailCursor`) & single-winner arbitration | Owning Node (origin) + Hub (`polyglot-server`, single-winner resolution) | Remote Clients |
| Local SQLite / `LocalSessionStore` / `cloud_entries` full entries | Embedding Host (`Desktop` / `Mobile`) or `ext/chat` archival drain | Remote Clients (never mutate) |

### 4.11 Schemas & Golden Fixtures to Update (Phase 2)

1. **`polyglot-acpd` (SoT):**
   - `spec/hub-protocol-v1.schema.json` (fold in `spec/drafts/catalog-detail-protocol.schema.json`; remove `consolidatedDiffs` from `SessionSnapshot`, `bytesBase64` from wire `QueuedPromptItem`, heavy fields from `TranscriptEntry` / `tool_call_patch`; add `session.entries.page[.result]`, `session.entry.detail.{get,result}`, `thought_patch`, `local_shell_patch`, `node.file.stream.pull` `entry_asset` source, `approval.requested` inline first page + pagination fields).
   - `spec/fixtures/hub_protocol_v1_golden.json` (migrate all `session_snapshot*`, `session_delta*`, `landed_trace*` fixtures to catalog form; add golden cases for `session_entries_page_{req,res}` incl. multi-page oversized text slice, `session_entry_detail_{get,res}` covering prefix append, `partGeneration` replacement, diff slice, exact-match `rawOutput` asset ref, `image` `ImageAssetRef`, and approval detail target, `node_file_stream_pull_entry_asset`, `approval_requested_{permission_paginated,question}`, and negative strict-rejection cases).
   - `crates/acpd-core/tests/hub_contract.rs` & `crates/acpd-core/src/state/tests.rs`.
   - *(Unchanged: `spec/acp-extensions.schema.json`, `spec/knowledge-v1.schema.json`.)*
2. **`polyglot-server`:**
   - `internal/protocol/testdata/hub-protocol-v1.schema.json` & `hub_protocol_v1_golden.json` (byte-for-byte sync from `polyglot-acpd`).
   - `internal/protocol/schema_contract_test.go`, `protocol_test.go`, `internal/hub/oversize_circuit_breaker_test.go`, `ext/docs/openapi-v1.yaml`, `ext/docs/docs_test.go`.
3. **`polyglot-client`:**
   - `app/test/fixtures/hub_protocol_v1_golden.json` (byte-for-byte sync from `polyglot-acpd`).
   - `app/test/services/hub_protocol_contract_test.dart`, `app/test/helpers/fake_acpd_engine_bridge.dart`.
   - `packages/polyglot_core/test/sot_contracts_test.dart`, `shared_mobile_contracts_test.dart`, `hub_outbound_frame_guard_test.dart`, plus new 256 KiB pagination & connection-wide single-flight golden suites.
   - `app/test/services/relay_snapshot_wire_budget_test.dart`, `relay_host_pagination_test.dart`, `relay_file_stream_uploader_test.dart`.
4. **`polyglot-mobile`:**
   - `test/fixtures/hub_protocol_v1_golden.json` (byte-for-byte sync from `polyglot-acpd`).
   - `test/domain/hub_protocol_golden_contract_test.dart`, `test/support/wire_fixtures.dart`.
   - `test/pda_relay_host_bridge_test.dart`, `test/pda_session_mirror_test.dart`, `test/polyglot_tool_portal_mobile_test.dart`.
5. **`polyglot-web`:**
   - `src/core/c2c/__fixtures__/hub_protocol_v1_golden.json` (byte-for-byte sync from `polyglot-acpd`).
   - `src/core/c2c/hubProtocolContract.test.ts`, `remoteSessionState.test.ts`, `hubSocket.test.ts`, `TranscriptEntryList.test.tsx`.

---

## 5. Merge & Production Rollout Order (Approved Option B)

### Dependency & Deployment Constraints

- `polyglot-server` automatically deploys shortly after merge to `main`, so Hub strict rejection MUST be sequenced **after** clients and hosts are upgraded and ready.
- `polyglot-acpd` is the protocol SoT (`spec/`), builds `acpd-ffi` (Desktop & Mobile), and builds `acpd-daemon` (pinned in `polyglot-server/acpd-daemon.lock.json`).
- `polyglot-mobile/pubspec.yaml` pins `polyglot-client` (`polyglot_core`, `polyglot_ui_kit`) by exact git commit SHA.
- `polyglot-web` is a standalone static SPA (not embedded in `polyglot-server`).
- `HubEnvelope.version` stays `1`, so additive server routes coexist cleanly during rollout while clients and hosts carry **zero** legacy wire compatibility code.
- **Two Server PRs Required:** `polyglot-server` auto-deploys on merge to `main`, so it MUST remain two separate PRs — `PR S1` (first, additive routes + archival) and `PR S2` (last, strict validation + `acpd-daemon.lock.json` bump + cleanup). All other repositories consolidate into one PR each (6 PRs total across all 5 repos), using clean internal commit boundaries inside each PR for commit-by-commit review without multiplying CI gate cycles.
- **Same-Window Cutover & Zero-Downtime Scope:** Because upgraded clients and hosts strictly reject legacy wire frames (zero backwards compatibility), remote sessions between mismatched Desktop, Mobile, Web, or cloud `acpd-daemon` versions will fail to open during a mixed-version window. Specifically, **cloud sessions will be briefly unable to open on upgraded clients** until `PR S2` completes the `acpd-daemon.lock.json` bump at the end of the window. Therefore, **Desktop (`PR C`), Mobile (`PR M`), Web (`PR W`), and the closing server cutover (`PR S2`) MUST execute within a single coordinated upgrade window**. References to **"zero downtime"** below apply strictly to the **Hub process (`polyglot-server`)** staying continuously available, not to cross-version peer interoperability.

### Step-by-Step Rollout Sequence

| Wave | Repo / PR | Live Impact | Gate Before Next Wave |
|---:|---|---|---|
| **1** | **`polyglot-server` PR S1 (Additive Routes + `ext/chat` Archival)** — adds `session.entry.detail.get` / `result` routing, `session.entries.page.result`, `session.diffs.read`, `GET /v1/nodes/{nodeId}/files/raw` `entry_asset` support, and `ext/chat` bounded catalog+detail worker teardown archival (plus transitional verbatim persistence when an un-upgraded daemon returns legacy full entries). Keeps `session.snapshot`/`session.delta` pass-through temporarily. | Auto-deploys on merge; **zero Hub process downtime** and existing pre-upgrade clients/hosts continue working normally | `/v1/health` shows new server version; route & archival tests (incl. transitional legacy archival) green |
| **2** | **`polyglot-acpd` PR A (SoT Schema + Rust Pager & `acpd-daemon`)** — folds schema draft into `spec/hub-protocol-v1.schema.json`, updates golden fixtures, aligns `ElicitationRequest`, and implements Rust 256 KiB pager, `detailTag`/`partGeneration`, `250 ms` running-entry throttle, `session.entry.detail.get`, `node.file.stream.pull` (`entry_asset`), outbound single-lane writer, and approval first-page pagination. | None (library/daemon release only) | `cargo test --workspace` green; publish `acpd-ffi` & `acpd-daemon` artifacts |
| **3** | **`polyglot-client` PR C (`polyglot_core` + Desktop Host & Client)** *(start of single coordinated upgrade window)* — `polyglot_core` shared 256 KiB pager + connection-wide single-flight scheduler (`15s` per-page deadline) + catalog/detail types; Desktop `RelayHostHandler` + `RelayFileStreamUploader` (`entry_asset`, `64 MiB` streaming) + Desktop UI + `polyglot_ui_kit` `portal` support. | None until Desktop binary rebuilt & restarted *(remote sessions with un-upgraded peers and cloud workers will briefly not open until Waves 4–5 finish)* | CI green; record `polyglot-client` `main` SHA; rebuild & restart Desktop |
| **4** | **`polyglot-mobile` PR M & `polyglot-web` PR W (parallel, same upgrade window)** — Mobile pins Wave 3 `client` SHA, updates `PdaRelayHostBridge` (shared `polyglot_core` 256 KiB pager + `entry_asset` streaming up to `64 MiB`), fixes local `polyglot_read_session`, and wires remote detail pull UI (remote thoughts collapsed, local thoughts auto-expand); Web adopts catalog/detail pull UI, connection-wide single-flight (`15s` deadline), and HTTP `Blob` image fetch. | Upgraded Desktop/Mobile/Web peers interoperate immediately on Catalog/Detail *(cloud sessions remain briefly unavailable until Wave 5 `PR S2` finishes immediately afterward)* | CI green; install new Mobile build & publish new Web `dist/` |
| **5** | **`polyglot-server` PR S2 (Strict Hub Gate + `acpd-daemon` Lock Bump & Cleanup, closing the same upgrade window)** — syncs SoT schema & golden fixtures, bumps `acpd-daemon.lock.json` to Wave 2 `acpd-daemon`, enables strict Hub validation rejecting missing required catalog fields or forbidden legacy fields (`invalid_payload`), and **deletes** `PR S1`'s transitional legacy archival branch from `ext/chat`. | Auto-deploys on merge; **zero Hub process downtime**; cloud sessions come online on Catalog/Detail and close the upgrade window | All 5 repos on strict Catalog/Detail with zero legacy branches; run full Acceptance Criteria verification (§7) |

---

## 6. Residual Engineering Considerations & Trade-Offs

With the major design questions resolved (Option B rollout, producer-projected `portal`/`toolName`, pull-driven running-card refresh, opaque `detailTag`/`partGeneration`, connection-wide single-flight, `ext/chat` bounded archival, approval page 1 inline + always-actionable buttons, exact-match `rawOutput` image dedup, `protocolVersion: 1`, Mobile `64 MiB` streaming & local-vs-remote thought behavior), four residual engineering constraints remain to track cleanly during Phase 2:

1. **In-Process FFI Persistence Boundary (§2.2):** Embedded `acpd-ffi` MUST continue emitting full internal events to local Desktop SQLite and Mobile `LocalSessionStore`; catalog projection sits strictly at the Network Relay Wire boundary (`RelayHostHandler`, `PdaRelayHostBridge`, `acpd-daemon` WS layer).
2. **Mobile `entry_asset` Streaming vs. Legacy Single-File JSON:** For disk files (`source.kind == "path"`), `file.openRead()` -> chunked HTTP `PUT` achieves true `O(64 KiB)` constant-memory streaming up to `64 MiB`. For historical `entry_asset` images embedded as base64 inside Mobile's single-file `<sessionId>.json` (no DB/storage migration), chunked `64 KiB` base64 decoding avoids allocating a second decoded `Uint8List`, while parsing `<sessionId>.json` itself still loads the JSON file into memory.
3. **Pull-Driven Running-Card Latency & Priority:** Pull-driven refresh eliminates all Hub detail-subscription state and leak classes; the trade-off is 1 RTT per live update (`250 ms` catalog throttle + `detail.get`). Placing running-card refresh at priority 3 (below active snapshot, approval detail, and explicit user pagination) in the connection-wide single-flight queue ensures a noisy running tool never starves user navigation.
4. **Non-Entry `SessionSnapshot` Metadata & `node.inventory`:** Stripping `consolidatedDiffs`, `QueuedPromptItem.bytesBase64`, and moving pending approvals to individual `<= 256 KiB` `approval.requested` frames keeps `session.snapshot` compact (with the `< 16 KiB` remaining-budget fallback to `entries: []` + `hasMoreBefore: true`). Large unpaginated `node.inventory` frames (many sessions + full `modelConfigOptions`) remain a separate future follow-up if session counts grow very large.

---

## 7. Acceptance Criteria (For Phase 2 Implementation Verification)

All verification tests MUST assert observable external behavior and MUST NOT bind to internal implementation details:

1. **Multi-Image Session First-Page Budget & Zero-Prefetch Invariant:**
   - Given a session containing **3× 5 MiB images** (embedded in tool call `content[]` and/or `rawOutput`), the initial `session.snapshot` (and any first catalog page) MUST be **`<= 256 KiB`** (complete UTF-8 encoded envelope bytes).
   - When the user never expands any remote detail entry (including across scrolling, reconnects, and re-subscriptions), total `session.entry.detail.get` requests MUST be **`0`** and total HTTP file/asset requests for tool images MUST be **`0`**.
2. **Lossless, Order-Preserving Exhaustive Pagination:**
   - Paginating continuously from the newest catalog page to `hasMoreBefore == false` MUST deliver every entry with **zero omissions, zero duplicates, and exact monotonic order**, including sessions containing a **single prose entry (`user_prompt` or `assistant_message`) exceeding 256 KiB** (spanning multiple pages with multi-byte UTF-8 characters at slice boundaries).
   - Paginating an entry's detail (`session.entry.detail.get`) to `hasMore == false` MUST reconstruct the exact original `tool_input`, `tool_output`, `diff`, `terminal`, `thought`, or `shell_stdout`/`shell_stderr` bytes without loss or duplication (including prefix continuation and `partGeneration` full-replacement reset on running entries).
3. **1 Mbps Throttled Link Liveness, Multi-Session Reconnect & Single-Flight Slot Recovery:**
   - Opening the 3× 5 MiB image session over a link rate-limited to **1 Mbps** MUST complete catalog load without disconnecting due to WebSocket Ping/Pong or write heartbeat timeout.
   - **Simultaneously reconnecting multiple sessions** (e.g., 3–5 active sessions on one client connection) over a **1 Mbps** throttled link MUST serialize page/snapshot traffic to at most 1 in-flight page across the whole connection and complete without heartbeat timeout disconnects.
   - **Dropped page-response recovery:** Dropping one in-flight page response (`session.entries.page.result`, `session.entry.detail.result`, or `session.snapshot`) MUST release the connection-wide single-flight slot once `PER_PAGE_DEADLINE` (`15s`) elapses, MUST NOT auto-retry the timed-out request, MUST display a manual retry affordance in the UI, and MUST allow other sessions on the same connection to continue loading pages immediately afterward; if a late response for the dropped request arrives later, it MUST be discarded by request ID and MUST NOT release a subsequent in-flight request's slot.
4. **Pending Approval Visibility & Immediate Actionability:**
   - Normal approvals (`<= 256 KiB`) render complete decision content immediately with zero extra detail requests.
   - Oversized approvals (`> 256 KiB`) render full decision metadata (`options`, `title`, `toolName`, `commandPreview`) plus page 1 inline (`<= 256 KiB`), clearly indicate `"Content partially shown"`, keep **Approve / Reject / swipe-left Allow All** immediately actionable without waiting for remaining pages, and load page 2+ on demand via `session.entry.detail.get` when the user inspects further.

---

## 8. Phase 2 Implementation Breakdown (6 PRs)

Phase 2 is consolidated into **6 PRs** (one PR per client/daemon repository, and two PRs for `polyglot-server` because merge to `main` auto-deploys and strict validation MUST merge last) to minimize redundant CI gate overhead while preserving every acceptance check. Inside each multi-layer PR, work is structured along explicit **internal commit boundaries** for focused commit-by-commit review:

| # | PR ID | Repo | Scope & Internal Commit Boundaries | Depends On | Verified Acceptance Criteria / Tests |
|---:|---|---|---|---|---|
| 1 | **PR S1** | `polyglot-server` | **Additive Hub Routes + `ext/chat` Archival (with Transitional Legacy Pass-Through):**<br>• *Commit 1 (Routes & `entry_asset` pipe):* Add `session.entry.detail.get` / `session.entry.detail.result` correlated routing, `session.entries.page.result`, `session.diffs.read`, extend `GET /v1/nodes/{nodeId}/files/raw` & `node.file.stream.pull` with `entry_asset` source; keep snapshot/delta pass-through temporarily.<br>• *Commit 2 (`ext/chat` archival):* Implement bounded catalog+detail archival drain before worker stop (`4s` initial snapshot timeout, `32` pages/entry, `256` total pages, `16 MiB` total inline image budget, `30s` post-snapshot drain deadline, partial-archive marker + `slog.Warn`), persisting legacy full entries verbatim without setting `archiveIncomplete` prior to `PR S2`. | Phase 1 ADR sign-off | Hub route unit/race tests; `entry_asset` HTTP pipe tests (incl. 304 ETag & tenant isolation); `ext/chat` archival complete, cap-exhaustion, and pre-`S2` legacy-verbatim tests; OpenAPI alignment test |
| 2 | **PR A** | `polyglot-acpd` | **SoT Schema, Golden Fixtures, Rust 256 KiB Pager & `acpd-daemon` Runtime:**<br>• *Commit 1 (SoT Schema & Goldens):* Fold `spec/drafts/catalog-detail-protocol.schema.json` into `spec/hub-protocol-v1.schema.json`; migrate & expand `spec/fixtures/hub_protocol_v1_golden.json` (catalog snapshots/deltas, multi-page oversized text, detail pull/prefix/replacement/asset-ref, paginated approval, `approval_requested_question`, negative strict-rejection cases); align `ElicitationRequest` -> `PendingQuestionPayload` schema.<br>• *Commit 2 (Rust Pager & `acpd-daemon`):* Implement Rust 256 KiB envelope-inclusive catalog/detail pager, opaque `detailTag`/`partGeneration`, exact-match `rawOutput` image dedup, `250 ms` running-entry catalog throttle (`0 ms` transition flush), `session.entry.detail.get`, `node.file.stream.pull` (`entry_asset` + `path`, streaming up to `64 MiB`), outbound single-lane page serializer, and approval page-1 splitting — strictly on `acpd-daemon` WS boundary (preserving full in-process FFI events). | Phase 1 ADR sign-off | `hub_contract.rs` full schema + bidirectional serde + negative rejection tests; AC1 (3×5 MB <= 256 KiB), AC2 (lossless multi-page text & detail + `partGeneration` reset), AC4 (oversized approval page 1 + `approvalId` detail pull) |
| 3 | **PR C** | `polyglot-client` | **`polyglot_core` Shared Pager + Desktop Host, `polyglot_ui_kit` Portals & Desktop Client UI:**<br>• *Commit 1 (`polyglot_core` & Goldens):* Add canonical Dart 256 KiB envelope-inclusive catalog/detail pager, `TextByteSlice`/`DiffTextSlice` reassembler, opaque `detailTag`/`partGeneration` helpers, exact-match `rawOutput` image dedup, catalog/detail wire types, strict field validation, and connection-wide single-flight page scheduler (`15s` per-page deadline, idempotent slot release, late-response request-ID isolation) in `HubClientTransport`; sync `hub_protocol_v1_golden.json`.<br>• *Commit 2 (Desktop Host, `polyglot_ui_kit` & UI):* Wire `RelayHostHandler` onto `polyglot_core` 256 KiB pager (`250 ms` throttle, single-lane page writer, `portal`/`toolName` projection, `session.entry.detail.get`, approval page 1); extend `RelayFileStreamUploader` for `entry_asset` streaming (`64 MiB`); update `PolyglotToolPresenter` for `portal`/`toolName`; update Desktop remote client UI (`ToolCallRow`, `ThoughtRow`, `LocalShellCard`, `ApprovalBar` partial banner, manual timeout retry affordance, `ReviewTab` via `session.diffs.read`, remote `Ctrl+F` scoped to catalog+cache). | **PR S1, PR A** | `polyglot_core` golden parity + connection-wide single-flight/`15s` deadline/late-response tests; AC1 (0 detail/file requests unopened), AC2 (full pagination UI reassembly), AC3 (1 Mbps single + multi-session reconnect + dropped-response recovery), AC4 (oversized approval immediately actionable + partial badge) |
| 4 | **PR M** | `polyglot-mobile` | **Mobile Host (`PdaRelayHostBridge`), Local Store Fix & On-Demand Detail Client UI:**<br>• *Commit 1 (Mobile Host & Local Store):* Pin Wave 3 `polyglot-client` SHA; replace count-only `_applySnapshotWireBudget` with shared `polyglot_core` 256 KiB pager, `250 ms` throttle, `portal`/`toolName` projection, `session.entry.detail.get`, and streaming `64 MiB` `node.file.stream.pull` (`path` via `file.openRead()`, `entry_asset` via chunked base64 decode); fix local `polyglot_read_session` to read authoritative `LocalSessionRecord`; sync golden.<br>• *Commit 2 (Mobile Client UI & Media Cache):* Wire `PdaSessionMirrorStore` & UI cards (`TranscriptEntryCard`, `SkyFleetDrawerOverlay`, `ApprovalSheetCard` partial banner + swipe-left Allow All intact, `RoomActionWhitelist` via `toolName`+`portal`) to catalog/detail pull with manual timeout retry; keep remote Studio thoughts collapsed by default (0 detail requests until tapped) while preserving local-session auto-expand; wire tool `ImageAssetRef` into `PdaRemoteMediaCache` (HTTP only). | **PR S1, PR A, PR C** | Mobile-as-host AC1/AC2 + streaming `64 MiB` `path` & chunked `entry_asset` tests; golden contract parity; AC1 (0 detail/HTTP requests unopened across scroll/reconnect), AC2 (multi-page text & running-card `detailTag` pull + collapse stop), AC3 (1 Mbps multi-session reconnect + dropped-response recovery), AC4 (oversized approval + swipe-left Allow All) |
| 5 | **PR W** | `polyglot-web` | **Web Catalog/Detail Pull UI & HTTP Image Streaming:**<br>• *Commit 1 (Protocol, Single-Flight & State):* Sync `hub_protocol_v1_golden.json`; update `HubSocket` (connection-wide single-flight with `15s` per-page deadline & late-response isolation, `session.entries.page.result`, `session.entry.detail.get`) and `remoteSessionState` (strict catalog parsing, text-slice reassembly, running-card pull refresh, collapse/disconnect stop).<br>• *Commit 2 (UI & HTTP Blob Images):* Update `TranscriptTracePrimitives` / `branchHelpers` (consume `portal` & on-demand detail), `ApprovalCard` (page 1 inline + partial banner + load more + manual retry), `TurnGraph` (duration label), and migrate remote images from WS `node.file.read` base64 to HTTP `GET /v1/nodes/{nodeId}/files/raw` -> `Blob` URL (revoked on unmount/eviction). | **PR S1, PR A** (co-deployed in Wave 3–4 window with **PR C, PR M**) | AC1/AC2/AC3/AC4 Vitest suites (incl. dropped-response `15s` recovery) + `hubProtocolContract.test.ts` + HTTP Blob fetch/revoke tests |
| 6 | **PR S2** | `polyglot-server` | **Strict Hub Validation Gate, `acpd-daemon.lock.json` Bump & Transitional Cleanup (Closes Upgrade Window):**<br>• *Commit 1 (SoT Sync & Daemon Lock Bump):* Sync SoT `hub-protocol-v1.schema.json` & `hub_protocol_v1_golden.json`; bump `acpd-daemon.lock.json` to Wave 2 `acpd-daemon` build.<br>• *Commit 2 (Strict Gate & Cleanup):* Enable strict Hub payload validation rejecting missing required catalog fields or forbidden legacy fields (`invalid_payload`); **delete** `PR S1`'s transitional legacy archival pass-through from `ext/chat`. *(Merge ONLY after Desktop, Mobile, and Web are upgraded to `PR C` / `PR M` / `PR W` within the same upgrade window.)* | **PR S1, PR A, PR C, PR M, PR W** (deployed) | Full `go test -race ./...`, SoT schema & golden parity, strict negative-payload rejection tests, cloud worker boot + catalog/detail archival E2E, end-to-end 1 Mbps throttled acceptance run across all devices |
