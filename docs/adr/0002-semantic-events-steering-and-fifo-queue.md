# ADR 0002: L2 Semantic Events, Two-Tier Graceful Steering, Background Work Semantics, and Strict FIFO Queueing

- Status: Accepted
- Date: 2026-12-15
- Repositories: `polyglot-acpd`, `polyglot-server`, `polyglot-client`, `polyglot-web`

## Context

Mid-turn user interaction across ACP coding agents currently suffers from five architectural and integration gaps:

1. **Provider steering mismatch**: `acpd-core` hardcoded `session/steer` and hardcoded `supportsNativeSteer: false` in `node.inventory`, whereas mainstream ACP adapters (`@agentclientprotocol/codex-acp` and `@agentclientprotocol/claude-agent-acp`) advertise top-level `initialize._meta.steering = { supported: true }` and implement `_session/steering` with `_meta.steering.idleBehavior: "promptRequired"` and typed outcomes (`injected` | `promptRequired` | `startedNewTurn` | `failed`). Meanwhile, `agy acp` (v1.5.31) and `grok agent stdio` (v1.0.112) do not yet advertise native steering RPCs.
2. **Broken fallback drain & race conditions**: When `steer_prompt` fell back to `session/cancel` + `steer_fallback_queued`, `run_prompt_turn` skipped draining on `StopReason::Cancelled`, leaving steered prompts stranded at the head of `queued_prompts`. Additionally, receiving `steer` during `Connecting` could fall through and spawn a concurrent `run_prompt_turn`, and `steer` fallback did not clear pending approvals before cancelling.
3. **Conflated foreground tools vs. long-running/background/scheduled work**: Modern agents run long-lived asynchronous triggers and monitors (`agy` `schedule` TIMER/CRON/`IsDaemon`, background `run_command`/`invoke_subagent`; Claude Code `CronCreate`/`ScheduleWakeup`/`Monitor`/`run_in_background`; Codex ACP v2 `state_update.background` & v1 `_meta.asyncTasks`; Grok `/loop` & background tasks). Treating all `in_progress` tool calls uniformly either blocks turn completion/interrupts indefinitely or mislabels running background tasks as `failed` on turn settlement.
4. **No L2 semantic aggregation boundary**: Engine consumers (`connection.rs`, `prompt.rs`) inspected raw L1 ACP updates and transcript arrays directly, leaving no clean, deterministic semantic boundary for tool-batch completion, background detachment, or future features such as file/session `rewind` checkpoints and observability spans.
5. **Queue integration gaps & over-complex queue controls**:
   - Product semantics call for a **strict FIFO queue** (direct send while busy -> enqueue; steer -> bypass queue), without queue reordering or promote-to-front controls.
   - Attachments were dropped in Flutter's `HubSessionMapper._parseQueuedPrompts` and on remote `enqueuePrompt`/`instantSendPrompt`.
   - `session.hydrate` did not restore persisted `queuedPrompts` into stateless `acpd-core`.
   - `/skill` and `/plan` slash commands were skipped during `enqueue`.
   - Changing model/thought-level/mode while busy sent immediate `session/set_config_option` RPCs mid-turn, risking provider rejection and mutating config for already-queued prompts.

## Provider ACP Survey (Verified 2026-12-15)

| Provider | Verified Version / Protocol | Native Steering | Long-Running / Background / Polling Primitives |
| :--- | :--- | :--- | :--- |
| **Codex** (`@agentclientprotocol/codex-acp`) | `v2.13.0` (live probe + source), ACP v1 & v2 | `_session/steering` (`_meta.steering.supported: true`, `idleBehavior: "promptRequired"`, `outcome: injected \| promptRequired \| startedNewTurn \| failed`); maps to `turn/steer` | ACP v2 `state_update.background` (`terminal`, `tool_call`, `subagent`); ACP v1 `_meta.asyncTasks` + `_session/async_task/stop` |
| **Claude Code** (`@agentclientprotocol/claude-agent-acp`) | Official ACP adapter, ACP v1 & v2 | `_session/steering` (`_meta.steering.supported: true`, `idleBehavior: "promptRequired"`), injected at next agent tool boundary | `CronCreate`, `/loop`, `ScheduleWakeup`, `Monitor`, `Bash(run_in_background: true)`, background subagents; ACP v2 `state_update.background` |
| **Antigravity** (`agy acp`) | `v1.5.31` (live probe), ACP v1 | None advertised yet (falls back cleanly to Tier-2; auto-upgrades when `_meta.steering` or `sessionCapabilities.steer` appears) | `schedule` (`DurationSeconds`, `CronExpression`, `IsDaemon`, `TimerCondition`), `run_command` (`IsDaemon: true`, async background tasks), `invoke_subagent` / `run_workflow` |
| **Grok** (`grok agent stdio`) | `v1.0.112` (live probe), ACP v1 + `_x.ai/*` | None advertised yet (`_meta.cancelRewind: true` + `x.ai/hooks` advertised); falls back cleanly to Tier-2 | `/loop` recurring prompts, background shell tasks (`/tasks`), background subagents / `workflow` |

## Decision

### 1. Synchronous L1 -> L2 Semantic Event Layer (`acpd-core::semantic`)

Introduce a deterministic, pure-state-machine L2 semantic event aggregator inside `acpd-core` driven synchronously alongside `SessionReducer` under the same session lock (zero async event-bus reordering races):

- **L1 Atomic ACP Events**: `ParsedSessionUpdate` (`tool_call`, `tool_call_update`, `state_update`, streaming chunks, etc.) and turn lifecycle signals (`turn_started`, `turn_settled`, `peer_closed`).
- **Tool Classifier (`ToolExecutionClass`)**: Classifies each tool call into either `Foreground` (blocking current-turn work) or `Background` (`Timer`, `Cron`, `Daemon`, `Monitor`, `Subagent`, `Terminal`) using three ordered rules:
  1. Protocol-level metadata: ACP v2 `state_update.background`, `_meta.asyncTasks`, or explicit `tool_call._meta` background flags.
  2. Structured `rawInput` hints: `IsDaemon: true`, `run_in_background: true`, `DurationSeconds`, `CronExpression`, `delaySeconds`, `async: true`.
  3. Declarative provider manifest rules (`spec/providers/*.yaml` `background_tool_names`, e.g. `schedule`, `CronCreate`, `ScheduleWakeup`, `Monitor`).
- **First L2 Event Family (`tool.*` & `background.*`)**:
  - `ToolStarted { tool_call_id, class, kind }`
  - `ToolSettled { tool_call_id, class, status, touched_paths, has_diffs }`
  - `ToolBatchOpened { active_foreground_count }` — first `Foreground` tool enters active execution in a turn.
  - `ToolBoundaryReached { settled_tool_ids, touched_paths, has_diffs, active_background_count }` — emitted at the exact atomic transition where `active_foreground_count` drops from `> 0` to `0` (strictly ignoring `Background` tasks).
  - `BackgroundTaskDetached { task }` / `BackgroundTaskSettled { task_id, status }` — unified cross-provider tracking for detached/long-running monitors, timers, daemons, and subagents.
- **Future Extensibility (`rewind`, checkpoints, o11y)**: Future checkpointing/rewind subscribers attach directly to `TurnStarted` and `ToolBoundaryReached` (carrying `touched_paths` and `has_diffs`) to record consistent rewind cursors without touching L1 transport code or waiting on background timers.

### 2. Updated Turn-End Semantics

- **Foreground tools** remain scoped to the active turn and are settled to `completed` (on `end_turn`) or `failed` (on `cancelled` / error / disconnect) when the turn terminates.
- **Background / scheduled / polling tasks** MUST NOT block turn termination, MUST NOT keep the session in `running` / `isBusy` once the foreground reply finishes, and MUST NOT be force-marked `failed` on normal turn completion (only on unexpected agent process disconnect). They are projected via `session.snapshot.backgroundTasks` and `background_tasks_replace` deltas.
- **Soft Foreground Yield for Providers Holding `session/prompt` Open (`agy acp`)**: Live wire probing of `agy acp` v1.5.31 confirmed that non-daemon `schedule(DurationSeconds)` holds the `session/prompt` RPC open as a wakeup channel after emitting the assistant reply + `usage_update` (`_meta.antigravity.turnUsage`), and resolves the old `session/prompt` immediately with `end_turn` (preserving the timer!) when a subsequent `session/prompt` arrives. `SemanticEventAggregator` emits `BackgroundWaitCandidate` when an LLM step finishes (`turnUsage`) after producing assistant output with zero active foreground tools and active background tasks; after a 300 ms quiet-window debounce with no new tool calls or chunks, `acpd-core` yields the foreground turn cleanly to `Idle`/`Done`, detaches the lingering `session/prompt` waiter (tagged by monotonic `active_turn_gen`), allows immediate user follow-up turns without queuing behind the timer, and wakes the session smoothly back to `Running` when the background timer later fires and streams its notification.

### 3. Dual-Channel Busy Dispatch: Strict FIFO Queue + Dedicated Steer Buffer

Separate queued follow-ups from mid-turn interrupts at the state-machine level:

- **Strict FIFO Queue (`queued_prompts`)**:
  - Direct send while busy (`dispatchMode: "enqueue"`) appends via `push_back`.
  - Auto-drains strictly FIFO (`pop_front`) on normal `end_turn` when unpaused.
  - Controls simplify to `remove`, `clear`, `pause`, `resume`, and in-place `update`; `reorder`, `promote`, `oldIndex`/`newIndex`/`targetIndex`, and the legacy `"queue"` dispatchMode alias are removed across all repositories (`polyglot-acpd`, `polyglot-server`, `polyglot`, `polyglot-web`).
- **Dedicated Steer Buffer (`steer_buffer`) + `steer_phase` (`idle` | `awaiting_tool_boundary` | `cancelling`)**:
  - Steer (`dispatchMode: "steer"`) always bypasses `queued_prompts` and is never blocked by `is_queue_paused`.
  - **Tier 1 (Native `_session/steering`)**: Used when the live agent advertised steering support (`initialize._meta.steering.supported == true` or `sessionCapabilities.steer`), `steer_phase == idle`, `steer_buffer` is empty, and the steer carries no conflicting model/config override. Sends `_session/steering` with `_meta.steering.idleBehavior: "promptRequired"` (falling back to any manifest/capability custom steer method on `-32601`):
    - `injected` -> append `UserPrompt { is_steered: true }`, ack `"steered"`.
    - `promptRequired` -> turn already finished; start a normal `run_prompt_turn` immediately (applying any staged config).
    - `failed` / `-32601` -> seamlessly fall through to Tier 2.
  - **Tier 2 (Tool-Boundary Graceful Steer + Manual Hard-Interrupt Escalation)**:
    - Appends the materialized prompt to `steer_buffer` (never spawning a concurrent `run_prompt_turn` during `Connecting`).
    - If `semantic.has_active_foreground_tools()` is `false` (thinking, streaming text, or only `Background` tasks active) OR `forceInterrupt == true` OR the session was already in `awaiting_tool_boundary` (second steer trigger):
      - Immediately cancel pending approvals, transition to `steer_phase = cancelling`, emit `steer_state_update`, and send `session/cancel`.
    - If `semantic.has_active_foreground_tools()` is `true` and not forced:
      - Transition to `steer_phase = awaiting_tool_boundary`, emit `steer_state_update`, and wait for `SemanticEvent::ToolBoundaryReached`.
      - On `ToolBoundaryReached`, automatically cancel pending approvals, transition to `cancelling`, and send `session/cancel`.
      - Manual rhythm control: pressing the steer shortcut a second time (or clicking "Force Interrupt") sets `forceInterrupt: true` and escalates immediately to `cancelling` — no arbitrary short timeout kills active file writes or builds behind the user's back.
    - When `run_prompt_turn` settles (even with `StopReason::Cancelled` caused by `steer_phase == cancelling`), it drains `steer_buffer.pop_front()` first, before consulting `queued_prompts`.
  - **Hard Stop (`prompt.cancel`)**: Remains an independent hard stop that cancels pending approvals, clears `steer_buffer`, resets `steer_phase` to `idle`, pauses `queued_prompts` (if non-empty), and sends `session/cancel`.

### 4. Prompt Integration: Attachments, Config/Model Snapshots, Skills, and Hydration

- **Materialize-at-Submit**: Every prompt entering `queued_prompts` or `steer_buffer` preserves its full `blocks` (images, files/folders, cross-turn quotes, expanded `/skill` prompts, pending `!cmd` local shell context) and `attachments` summaries across `queue_replace`, `steer_state_update`, `session.snapshot`, `session.hydrate`, Flutter `HubSessionMapper`, SQLite persistence, and remote C2C forwarding.
- **Provider Switch Busy Guard**: Switching providers mid-turn is prohibited across all clients and enforced in `acpd-core::handle_session_switch_provider` (`session_busy`).
- **Per-Item `configOverrides` + Deferred Busy Config**:
  - Changing `model`, `thought_level`, `speed`, `mode`, or `collaboration_mode` while a turn is busy updates the session's staged config (`config_options`, `preferred_*`, `deferred_config_updates`) and emits `config_options_replace` immediately for UI feedback, deferring the live ACP `session/set_config_option` RPC to turn boundaries so running turns are never disrupted.
  - Each `QueuedPrompt` (in FIFO queue or `steer_buffer`) snapshots `configOverrides` (and optional `restoreConfigAfterTurn`, e.g., for queued `/plan <args>`) at submit time. Before executing any dequeued or steered turn, `run_prompt_turn` applies the item's config overrides cleanly at the idle boundary, and restores/syncs staged session config once draining completes.

## Protocol Changes (Hub Protocol v1)

- `prompt.send`: optional `configOverrides` (`Record<string, string>`), `restoreConfigAfterTurn` (`Record<string, string>`), `forceInterrupt` (`boolean`). Canonical busy modes are `"enqueue"` and `"steer"`.
- `prompt.queue.control`: actions reduced to `"pause" | "resume" | "remove" | "clear" | "update"` (removed `"reorder"`, `"promote"`, `oldIndex`, `newIndex`, `targetIndex`).
- `QueuedPromptRecord`: optional `configOverrides`, `restoreConfigAfterTurn`.
- `session.hydrate`: optional `queuedPrompts`, `isQueuePaused`, `queuePauseReason`.
- `session.snapshot`: optional `steerPhase` (`"idle" | "awaiting_tool_boundary" | "cancelling"`), `steerBuffer` (`QueuedPromptRecord[]`), `backgroundTasks` (`BackgroundTaskRecord[]`).
- `session.delta` (`TranscriptDeltaOp`): additive `steer_state_update` (`phase`, `bufferedPrompts`) and `background_tasks_replace` (`tasks`).
- `AgentDescriptor`: `supportsNativeSteer` populated dynamically from `InitializeResult`.

## Consequences

- Codex (`v2.13.0+`) and Claude Code ACP immediately gain true native `_session/steering` with zero-race `promptRequired` fallback.
- Antigravity and Grok gain safe tool-boundary graceful interruption with instant manual hard-interrupt escalation and zero stranded steer messages.
- Scheduled/polling/background tools (`schedule`, `CronCreate`, `ScheduleWakeup`, `Monitor`, `IsDaemon`, `state_update.background`, `asyncTasks`) no longer block turn completion or interrupts.
- Attachments, `/skill`, `/plan`, and mid-turn model/mode changes survive queueing, steering, remote C2C relay, and restart hydration intact.
- The synchronous L2 `semantic.rs` layer provides the exact event substrate required for upcoming `rewind` / checkpointing work.
