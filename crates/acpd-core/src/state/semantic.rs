//! Synchronous, deterministic L1 -> L2 semantic event aggregator (ADR-0002).
//!
//! Aggregates fine-grained atomic ACP `session/update` notifications into high-level
//! business-semantic events (starting with the `tool.*` and `background.*` families):
//! - Distinguishes **Foreground Blocking** tools from **Background / Detached / Scheduled**
//!   work (`schedule`, `CronCreate`, `ScheduleWakeup`, `Monitor`, `IsDaemon`, `run_in_background`,
//!   ACP v2 `state_update.background`, `_meta.asyncTasks`).
//! - Emits [`SemanticEvent::ToolBoundaryReached`] at the exact atomic transition where the
//!   active foreground tool count drops from `> 0` to `0`, carrying `settled_tool_ids`,
//!   `touched_paths`, and `has_diffs` for Tier-2 graceful steering and future `rewind` checkpoints.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::{
    AcpBackgroundWorkItem, ParsedSessionUpdate, StopReason, ToolCallContent, ToolCallLocation,
    ToolCallStatus,
};
use crate::hub::{BackgroundTaskKind, BackgroundTaskRecord, BackgroundTaskStatus};

/// Built-in cross-provider background/scheduled/monitoring tool names (case-insensitive).
const DEFAULT_BACKGROUND_TOOL_NAMES: &[&str] =
    &["schedule", "croncreate", "schedulewakeup", "monitor"];

/// Classification of a tool call into foreground blocking work vs. detached background work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolExecutionClass {
    Foreground,
    Background(BackgroundTaskKind),
}

impl ToolExecutionClass {
    pub fn is_background(self) -> bool {
        matches!(self, Self::Background(_))
    }

    pub fn background_kind(self) -> Option<BackgroundTaskKind> {
        match self {
            Self::Foreground => None,
            Self::Background(k) => Some(k),
        }
    }
}

/// High-level L2 domain events aggregated deterministically from atomic L1 ACP updates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SemanticEvent {
    ToolStarted {
        tool_call_id: String,
        title: String,
        class: ToolExecutionClass,
    },
    ToolSettled {
        tool_call_id: String,
        class: ToolExecutionClass,
        status: ToolCallStatus,
        touched_paths: Vec<String>,
        has_diffs: bool,
    },
    /// Fired when the active foreground blocking tool count transitions `0 -> 1`.
    ToolBatchOpened {
        active_foreground_count: usize,
    },
    /// Fired at the exact atomic window when active foreground blocking tools drop `>0 -> 0`.
    /// Detached background/scheduled/monitor tasks never block this boundary.
    ToolBoundaryReached {
        settled_tool_ids: Vec<String>,
        touched_paths: Vec<String>,
        has_diffs: bool,
        active_background_count: usize,
    },
    BackgroundTaskDetached {
        task: BackgroundTaskRecord,
    },
    BackgroundTaskSettled {
        task_id: String,
        status: BackgroundTaskStatus,
    },
    /// Fired when an LLM step finishes (`usage_update` with `turnUsage`) after producing
    /// assistant text, with zero active foreground tools and at least one running background
    /// task (e.g. `agy acp` holding `session/prompt` open while waiting on a `schedule` timer).
    BackgroundWaitCandidate {
        active_background_count: usize,
    },
}

/// Stateless classifier resolving foreground vs. detached background work using
/// protocol metadata, structured tool input hints, and provider manifest rules.
#[derive(Debug, Clone, Default)]
pub struct ToolClassifier {
    extra_background_names: Vec<String>,
}

impl ToolClassifier {
    pub fn new(background_tool_names: Vec<String>) -> Self {
        let normalized = background_tool_names
            .into_iter()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect();
        Self {
            extra_background_names: normalized,
        }
    }

    pub fn classify(
        &self,
        title: &str,
        kind: Option<&str>,
        raw_input: Option<&Value>,
        is_background_meta: bool,
    ) -> ToolExecutionClass {
        let title_lower = title.trim().to_ascii_lowercase();

        // 1. Structured rawInput hints (highest semantic fidelity for kind)
        if let Some(obj) = raw_input.and_then(Value::as_object) {
            let has_cron = obj
                .get("CronExpression")
                .or_else(|| obj.get("cronExpression"))
                .or_else(|| obj.get("cron_expression"))
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty());
            if has_cron {
                return ToolExecutionClass::Background(BackgroundTaskKind::Cron);
            }

            let is_daemon = obj
                .get("IsDaemon")
                .or_else(|| obj.get("isDaemon"))
                .or_else(|| obj.get("is_daemon"))
                .and_then(Value::as_bool)
                == Some(true);
            if is_daemon {
                return ToolExecutionClass::Background(BackgroundTaskKind::Daemon);
            }

            let run_in_bg = obj
                .get("run_in_background")
                .or_else(|| obj.get("runInBackground"))
                .or_else(|| obj.get("background"))
                .and_then(Value::as_bool)
                == Some(true);
            if run_in_bg {
                let bg_kind = if kind.is_some_and(|k| k.eq_ignore_ascii_case("subagent"))
                    || title_lower.contains("subagent")
                    || title_lower == "agent"
                {
                    BackgroundTaskKind::Subagent
                } else {
                    BackgroundTaskKind::Daemon
                };
                return ToolExecutionClass::Background(bg_kind);
            }

            let has_duration = obj
                .get("DurationSeconds")
                .or_else(|| obj.get("durationSeconds"))
                .or_else(|| obj.get("duration_seconds"))
                .or_else(|| obj.get("delaySeconds"))
                .or_else(|| obj.get("delay_seconds"))
                .is_some();
            if has_duration
                && (title_lower.contains("schedule")
                    || title_lower.contains("timer")
                    || title_lower.contains("wakeup")
                    || obj.get("Prompt").or_else(|| obj.get("prompt")).is_some())
            {
                return ToolExecutionClass::Background(BackgroundTaskKind::Timer);
            }
        }

        // 2. Explicit protocol _meta background flag
        if is_background_meta {
            let bg_kind = infer_kind_from_title_or_kind(&title_lower, kind);
            return ToolExecutionClass::Background(bg_kind);
        }

        // 3. Declarative manifest + built-in background/polling tool names
        if self.matches_background_name(&title_lower) {
            let bg_kind = infer_kind_from_title_or_kind(&title_lower, kind);
            return ToolExecutionClass::Background(bg_kind);
        }

        ToolExecutionClass::Foreground
    }

    fn matches_background_name(&self, title_lower: &str) -> bool {
        let matches_one = |name: &str| {
            title_lower == name
                || title_lower == format!("run {name}")
                || title_lower.ends_with(&format!(" {name}"))
                || title_lower.starts_with(&format!("{name}:"))
                || title_lower.starts_with(&format!("{name} "))
                || title_lower.starts_with(&format!("{name}("))
        };
        DEFAULT_BACKGROUND_TOOL_NAMES.iter().any(|n| matches_one(n))
            || self
                .extra_background_names
                .iter()
                .any(|n| matches_one(n.as_str()))
    }
}

fn infer_kind_from_title_or_kind(title_lower: &str, kind: Option<&str>) -> BackgroundTaskKind {
    if title_lower.contains("cron") {
        return BackgroundTaskKind::Cron;
    }
    if title_lower.contains("schedule")
        || title_lower.contains("timer")
        || title_lower.contains("wakeup")
    {
        return BackgroundTaskKind::Timer;
    }
    if title_lower.contains("monitor") || title_lower.contains("watch") {
        return BackgroundTaskKind::Monitor;
    }
    if title_lower.contains("subagent") || kind.is_some_and(|k| k.eq_ignore_ascii_case("subagent"))
    {
        return BackgroundTaskKind::Subagent;
    }
    if kind.is_some_and(|k| k.eq_ignore_ascii_case("execute") || k.eq_ignore_ascii_case("terminal"))
    {
        return BackgroundTaskKind::Terminal;
    }
    BackgroundTaskKind::ToolCall
}

fn map_v2_background_kind(raw: &str) -> BackgroundTaskKind {
    match raw.trim().to_ascii_lowercase().as_str() {
        "timer" => BackgroundTaskKind::Timer,
        "cron" => BackgroundTaskKind::Cron,
        "daemon" => BackgroundTaskKind::Daemon,
        "monitor" => BackgroundTaskKind::Monitor,
        "subagent" => BackgroundTaskKind::Subagent,
        "terminal" => BackgroundTaskKind::Terminal,
        "tool_call" | "toolcall" => BackgroundTaskKind::ToolCall,
        _ => BackgroundTaskKind::Other,
    }
}

#[derive(Debug, Clone)]
struct ForegroundToolTracker {
    title: String,
    kind: Option<String>,
    status: ToolCallStatus,
    detail: Option<String>,
    touched_paths: BTreeSet<String>,
    has_diffs: bool,
}

/// Deterministic, synchronous per-session L2 semantic event aggregator.
#[derive(Debug, Clone, Default)]
pub struct SemanticEventAggregator {
    classifier: ToolClassifier,
    active_foreground: BTreeMap<String, ForegroundToolTracker>,
    batch_settled_ids: Vec<String>,
    batch_touched_paths: BTreeSet<String>,
    batch_has_diffs: bool,
    background_tasks: BTreeMap<String, BackgroundTaskRecord>,
    background_tool_call_ids: BTreeSet<String>,
    orchestrated_task_ids: BTreeSet<String>,
    inferred_subagent_task_ids: BTreeSet<String>,
    explicit_subagent_task_ids: BTreeSet<String>,
    cancelled_background_ids: BTreeSet<String>,
    spoke_after_detach: BTreeSet<String>,
    saw_assistant_output_in_step: bool,
    background_dirty: bool,
}

impl SemanticEventAggregator {
    pub fn new(background_tool_names: Vec<String>) -> Self {
        Self {
            classifier: ToolClassifier::new(background_tool_names),
            ..Self::default()
        }
    }

    pub fn set_background_tool_names(&mut self, names: Vec<String>) {
        self.classifier = ToolClassifier::new(names);
    }

    /// Resets per-turn step tracking when a new foreground turn begins.
    pub fn on_turn_started(&mut self) {
        self.saw_assistant_output_in_step = false;
    }

    /// True if at least one Foreground Blocking tool call is currently executing.
    /// Background/scheduled/monitoring tasks are strictly excluded.
    pub fn has_active_foreground_tools(&self) -> bool {
        !self.active_foreground.is_empty()
    }

    /// Number of currently running detached background tasks (including externally
    /// orchestrated child sessions).
    pub fn active_background_count(&self) -> usize {
        self.background_tasks
            .values()
            .filter(|t| t.status == BackgroundTaskStatus::Running)
            .count()
    }

    /// Number of currently running in-agent detached background tasks (excluding externally
    /// orchestrated child sessions and provider-inferred in-turn subagents).
    ///
    /// Foreground soft-yield must only consider genuinely detached in-agent background work so
    /// orchestrated child sessions and synchronous in-turn AGY subagents never prematurely
    /// soft-yield the parent's own foreground turns (`P0-1`).
    pub fn active_agent_background_count(&self) -> usize {
        self.background_tasks
            .iter()
            .filter(|(id, t)| {
                t.status == BackgroundTaskStatus::Running
                    && !self.orchestrated_task_ids.contains(*id)
                    && !self.inferred_subagent_task_ids.contains(*id)
            })
            .count()
    }

    /// Set of `tool_call_id`s classified as detached background work (excluded from
    /// foreground turn-end `failed` settlement).
    pub fn background_tool_call_ids(&self) -> &BTreeSet<String> {
        &self.background_tool_call_ids
    }

    /// Returns active running background tasks for Hub snapshot / delta projection.
    pub fn background_tasks_snapshot(&self) -> Vec<BackgroundTaskRecord> {
        self.background_tasks
            .values()
            .filter(|t| t.status == BackgroundTaskStatus::Running)
            .cloned()
            .collect()
    }

    /// Consumes the dirty flag indicating `background_tasks_snapshot()` changed.
    pub fn take_background_dirty(&mut self) -> bool {
        std::mem::take(&mut self.background_dirty)
    }

    /// Inserts or updates a detached background task (such as a tracked child session)
    /// without affecting active foreground blocking tool tracking (`TD-002a`).
    pub fn upsert_background_task(&mut self, task: BackgroundTaskRecord) -> bool {
        if task.status == BackgroundTaskStatus::Running {
            self.cancelled_background_ids.remove(&task.id);
            self.orchestrated_task_ids.insert(task.id.clone());
        } else {
            self.orchestrated_task_ids.remove(&task.id);
        }
        if self.background_tasks.get(&task.id) != Some(&task) {
            self.background_tasks.insert(task.id.clone(), task);
            self.background_dirty = true;
            true
        } else {
            false
        }
    }

    /// Transitions a tracked background task to a terminal status (`completed`, `failed`,
    /// or `stopped`) without touching foreground tools or sibling background tasks (`TD-002a`).
    pub fn settle_background_task(&mut self, task_id: &str, status: BackgroundTaskStatus) -> bool {
        self.spoke_after_detach.remove(task_id);
        if status != BackgroundTaskStatus::Running {
            self.orchestrated_task_ids.remove(task_id);
        }
        let Some(existing) = self.background_tasks.get_mut(task_id) else {
            return false;
        };
        if existing.status != status {
            existing.status = status;
            self.background_dirty = true;
            true
        } else {
            false
        }
    }

    /// Explicitly stops a single currently running detached background task (`TD-002a`).
    /// Returns the stopped record if `task_id` was actively running, or `None` otherwise.
    pub fn cancel_background_task(&mut self, task_id: &str) -> Option<BackgroundTaskRecord> {
        self.spoke_after_detach.remove(task_id);
        self.orchestrated_task_ids.remove(task_id);
        let existing = self.background_tasks.get_mut(task_id)?;
        if existing.status != BackgroundTaskStatus::Running {
            return None;
        }
        existing.status = BackgroundTaskStatus::Stopped;
        self.cancelled_background_ids.insert(task_id.to_string());
        self.background_dirty = true;
        Some(existing.clone())
    }

    /// Observes one atomic L1 ACP `ParsedSessionUpdate` synchronously and returns
    /// any aggregated L2 [`SemanticEvent`]s produced by this transition.
    pub fn observe_update(
        &mut self,
        update: &ParsedSessionUpdate,
        now: &str,
    ) -> Vec<SemanticEvent> {
        match update {
            ParsedSessionUpdate::ToolCall {
                tool_call_id,
                title,
                kind,
                status,
                locations,
                content,
                raw_input,
                is_background_meta,
                subagent_id,
                ..
            } => {
                if let Some(sub_id) = subagent_id.as_deref() {
                    return self.handle_subagent_tool_event(sub_id, now);
                }
                self.handle_tool_call(
                    tool_call_id,
                    title,
                    kind.as_deref(),
                    *status,
                    locations,
                    content,
                    raw_input.as_ref(),
                    *is_background_meta,
                    now,
                )
            }
            ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id,
                title,
                kind,
                status,
                locations,
                content,
                raw_input,
                is_background_meta,
                subagent_id,
                ..
            } => {
                if let Some(sub_id) = subagent_id.as_deref() {
                    return self.handle_subagent_tool_event(sub_id, now);
                }
                self.handle_tool_call_update(
                    tool_call_id,
                    title.as_deref(),
                    kind.as_deref(),
                    *status,
                    locations.as_deref(),
                    content.as_deref(),
                    raw_input.as_ref(),
                    *is_background_meta,
                    now,
                )
            }
            ParsedSessionUpdate::SubagentUpdate {
                session_id,
                title,
                description,
                state,
                ..
            } => {
                let status = state
                    .as_deref()
                    .map(crate::hub::SubagentStatus::from_wire)
                    .unwrap_or(crate::hub::SubagentStatus::Running);
                let is_active = !status.is_terminal() && status != crate::hub::SubagentStatus::Idle;
                let id = format!("subagent:{session_id}");
                self.inferred_subagent_task_ids.remove(&id);
                self.explicit_subagent_task_ids.insert(id);
                let label = title.as_deref().or(description.as_deref());
                self.handle_subagent_activity(session_id, label, is_active, state.as_deref(), now)
            }
            ParsedSessionUpdate::StateUpdate { state, background } => {
                let mut events = if let Some(items) = background {
                    self.reconcile_v2_background(items, now)
                } else {
                    Vec::new()
                };
                if state
                    .as_deref()
                    .is_some_and(|s| s.eq_ignore_ascii_case("idle"))
                {
                    if background.is_none() && self.saw_assistant_output_in_step {
                        events.extend(self.promote_non_blocking_foreground_tools(now));
                    }
                    if self.active_foreground.is_empty() {
                        let active_bg = self.active_agent_background_count();
                        if active_bg > 0 {
                            events.push(SemanticEvent::BackgroundWaitCandidate {
                                active_background_count: active_bg,
                            });
                        }
                    }
                }
                events
            }
            ParsedSessionUpdate::TurnCompleted { stop_reason, .. } => {
                if *stop_reason != StopReason::EndTurn {
                    return Vec::new();
                }
                let mut events = if self.saw_assistant_output_in_step {
                    self.promote_non_blocking_foreground_tools(now)
                } else {
                    Vec::new()
                };
                let active_bg = self.active_agent_background_count();
                if self.active_foreground.is_empty() && active_bg > 0 {
                    events.push(SemanticEvent::BackgroundWaitCandidate {
                        active_background_count: active_bg,
                    });
                }
                events
            }
            ParsedSessionUpdate::SubagentActivity {
                subagent_id,
                description,
                is_active,
                status,
                ..
            } => self.handle_subagent_activity(
                subagent_id,
                description.as_deref(),
                *is_active,
                status.as_deref(),
                now,
            ),
            ParsedSessionUpdate::AgentMessageChunk {
                text, subagent_id, ..
            } => {
                if !text.trim().is_empty() && subagent_id.is_none() {
                    if !self
                        .active_foreground
                        .values()
                        .any(|t| t.status == ToolCallStatus::Pending)
                    {
                        self.saw_assistant_output_in_step = true;
                    }
                    for (id, task) in &self.background_tasks {
                        if task.status == BackgroundTaskStatus::Running
                            && !self.orchestrated_task_ids.contains(id)
                        {
                            self.spoke_after_detach.insert(id.clone());
                        }
                    }
                }
                Vec::new()
            }
            ParsedSessionUpdate::UsageUpdate {
                turn_usage: Some(_),
                ..
            } => {
                if !self.saw_assistant_output_in_step {
                    return Vec::new();
                }
                let mut events = self.promote_non_blocking_foreground_tools(now);
                let active_bg = self.active_agent_background_count();
                if self.active_foreground.is_empty() && active_bg > 0 {
                    events.push(SemanticEvent::BackgroundWaitCandidate {
                        active_background_count: active_bg,
                    });
                }
                events
            }
            _ => Vec::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_tool_call(
        &mut self,
        tool_call_id: &str,
        title: &str,
        kind: Option<&str>,
        status: ToolCallStatus,
        locations: &[ToolCallLocation],
        content: &[ToolCallContent],
        raw_input: Option<&Value>,
        is_background_meta: bool,
        now: &str,
    ) -> Vec<SemanticEvent> {
        let mut events = Vec::new();
        let class = self
            .classifier
            .classify(title, kind, raw_input, is_background_meta);
        let (touched, has_diffs) = collect_paths_and_diffs(locations, content);

        match class {
            ToolExecutionClass::Foreground => {
                self.saw_assistant_output_in_step = false;
                if matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress) {
                    let was_empty = self.active_foreground.is_empty();
                    self.active_foreground.insert(
                        tool_call_id.to_string(),
                        ForegroundToolTracker {
                            title: title.to_string(),
                            kind: kind.map(ToString::to_string),
                            status,
                            detail: extract_background_detail(raw_input),
                            touched_paths: touched,
                            has_diffs,
                        },
                    );
                    if was_empty {
                        events.push(SemanticEvent::ToolBatchOpened {
                            active_foreground_count: self.active_foreground.len(),
                        });
                    }
                    events.push(SemanticEvent::ToolStarted {
                        tool_call_id: tool_call_id.to_string(),
                        title: title.to_string(),
                        class,
                    });
                } else {
                    events.push(SemanticEvent::ToolSettled {
                        tool_call_id: tool_call_id.to_string(),
                        class,
                        status,
                        touched_paths: touched.into_iter().collect(),
                        has_diffs,
                    });
                }
            }
            ToolExecutionClass::Background(bg_kind) => {
                self.background_tool_call_ids
                    .insert(tool_call_id.to_string());
                let bg_status = if matches!(status, ToolCallStatus::Failed) {
                    BackgroundTaskStatus::Failed
                } else if matches!(status, ToolCallStatus::Completed)
                    && !matches!(
                        bg_kind,
                        BackgroundTaskKind::Timer
                            | BackgroundTaskKind::Cron
                            | BackgroundTaskKind::Daemon
                            | BackgroundTaskKind::Monitor
                    )
                {
                    BackgroundTaskStatus::Completed
                } else {
                    // Timers, crons, daemons, and monitors return immediately as tool calls
                    // while their scheduled/background execution continues across turns.
                    BackgroundTaskStatus::Running
                };
                let task = BackgroundTaskRecord {
                    id: tool_call_id.to_string(),
                    tool_call_id: Some(tool_call_id.to_string()),
                    title: title.to_string(),
                    kind: bg_kind,
                    status: bg_status,
                    started_at: Some(now.to_string()),
                    detail: extract_background_detail(raw_input),
                };
                if self.background_tasks.get(&task.id) != Some(&task) {
                    self.background_tasks.insert(task.id.clone(), task.clone());
                    self.background_dirty = true;
                }
                events.push(SemanticEvent::ToolStarted {
                    tool_call_id: tool_call_id.to_string(),
                    title: title.to_string(),
                    class,
                });
                if bg_status == BackgroundTaskStatus::Running {
                    events.push(SemanticEvent::BackgroundTaskDetached { task });
                }
            }
        }

        events
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_tool_call_update(
        &mut self,
        tool_call_id: &str,
        title: Option<&str>,
        kind: Option<&str>,
        status: Option<ToolCallStatus>,
        locations: Option<&[ToolCallLocation]>,
        content: Option<&[ToolCallContent]>,
        raw_input: Option<&Value>,
        is_background_meta: bool,
        now: &str,
    ) -> Vec<SemanticEvent> {
        let mut events = Vec::new();
        let (new_paths, new_diffs) =
            collect_paths_and_diffs(locations.unwrap_or(&[]), content.unwrap_or(&[]));

        // Check if an active foreground tool just revealed background metadata/input and detached.
        if let Some(tracker) = self.active_foreground.get(tool_call_id) {
            let eff_title = title.unwrap_or(&tracker.title);
            let eff_kind = kind.or(tracker.kind.as_deref());
            let reclassified =
                self.classifier
                    .classify(eff_title, eff_kind, raw_input, is_background_meta);
            if let ToolExecutionClass::Background(bg_kind) = reclassified {
                let removed = self.active_foreground.remove(tool_call_id).unwrap();
                self.background_tool_call_ids
                    .insert(tool_call_id.to_string());
                let task = BackgroundTaskRecord {
                    id: tool_call_id.to_string(),
                    tool_call_id: Some(tool_call_id.to_string()),
                    title: title.unwrap_or(&removed.title).to_string(),
                    kind: bg_kind,
                    status: BackgroundTaskStatus::Running,
                    started_at: Some(now.to_string()),
                    detail: extract_background_detail(raw_input),
                };
                self.background_tasks.insert(task.id.clone(), task.clone());
                self.background_dirty = true;
                events.push(SemanticEvent::BackgroundTaskDetached { task });
                if self.active_foreground.is_empty() {
                    events.push(self.emit_tool_boundary());
                }
                return events;
            }
        }

        // Update tracked foreground tool call.
        if let Some(tracker) = self.active_foreground.get_mut(tool_call_id) {
            if let Some(t) = title {
                tracker.title = t.to_string();
            }
            if let Some(k) = kind {
                tracker.kind = Some(k.to_string());
            }
            if let Some(st) = status {
                if tracker.status == ToolCallStatus::Pending && st != ToolCallStatus::Pending {
                    self.saw_assistant_output_in_step = false;
                }
                tracker.status = st;
            }
            if tracker.detail.is_none() {
                tracker.detail = extract_background_detail(raw_input);
            }
            tracker.touched_paths.extend(new_paths.clone());
            tracker.has_diffs |= new_diffs;

            if let Some(st @ (ToolCallStatus::Completed | ToolCallStatus::Failed)) = status {
                let finished = self.active_foreground.remove(tool_call_id).unwrap();
                let paths_vec: Vec<String> = finished.touched_paths.iter().cloned().collect();
                self.batch_settled_ids.push(tool_call_id.to_string());
                self.batch_touched_paths.extend(finished.touched_paths);
                self.batch_has_diffs |= finished.has_diffs;
                events.push(SemanticEvent::ToolSettled {
                    tool_call_id: tool_call_id.to_string(),
                    class: ToolExecutionClass::Foreground,
                    status: st,
                    touched_paths: paths_vec,
                    has_diffs: finished.has_diffs,
                });
                if self.active_foreground.is_empty() {
                    events.push(self.emit_tool_boundary());
                }
            }
            return events;
        }

        // Update tracked background task if terminal status arrived.
        if let Some(bg) = self.background_tasks.get_mut(tool_call_id) {
            if let Some(t) = title {
                bg.title = t.to_string();
                self.background_dirty = true;
            }
            if let Some(st @ (ToolCallStatus::Completed | ToolCallStatus::Failed)) = status {
                // For trigger tools (timers/crons/daemons/monitors), a `Completed` update
                // BEFORE the assistant speaks merely means the trigger was armed (e.g. Claude
                // `CronCreate`); once the assistant has spoken after detachment, `Completed`
                // signals the timer/trigger actually fired and finished (e.g. `agy` `schedule`).
                let is_trigger_tool = matches!(
                    bg.kind,
                    BackgroundTaskKind::Timer
                        | BackgroundTaskKind::Cron
                        | BackgroundTaskKind::Daemon
                        | BackgroundTaskKind::Monitor
                );
                let fired_after_reply = self.spoke_after_detach.contains(tool_call_id);
                if st == ToolCallStatus::Failed || !is_trigger_tool || fired_after_reply {
                    let next_status = if st == ToolCallStatus::Failed {
                        BackgroundTaskStatus::Failed
                    } else {
                        BackgroundTaskStatus::Completed
                    };
                    self.spoke_after_detach.remove(tool_call_id);
                    if bg.status != next_status {
                        bg.status = next_status;
                        self.background_dirty = true;
                        events.push(SemanticEvent::BackgroundTaskSettled {
                            task_id: tool_call_id.to_string(),
                            status: next_status,
                        });
                    }
                }
            }
        }

        events
    }

    fn reconcile_v2_background(
        &mut self,
        items: &[AcpBackgroundWorkItem],
        now: &str,
    ) -> Vec<SemanticEvent> {
        let mut events = Vec::new();
        let mut live_ids = BTreeSet::new();
        let mut detached_foreground = false;

        for item in items {
            live_ids.insert(item.id.clone());
            if let Some(tcid) = item.tool_call_id.as_deref() {
                self.background_tool_call_ids.insert(tcid.to_string());
                if self.active_foreground.remove(tcid).is_some() {
                    detached_foreground = true;
                }
            } else if self.active_foreground.remove(&item.id).is_some() {
                self.background_tool_call_ids.insert(item.id.clone());
                detached_foreground = true;
            }
            if self.cancelled_background_ids.contains(&item.id) {
                continue;
            }

            let kind = map_v2_background_kind(&item.kind);
            let title = item
                .title
                .clone()
                .unwrap_or_else(|| format!("{} {}", item.kind, item.id));
            let record = BackgroundTaskRecord {
                id: item.id.clone(),
                tool_call_id: item.tool_call_id.clone(),
                title,
                kind,
                status: BackgroundTaskStatus::Running,
                started_at: self
                    .background_tasks
                    .get(&item.id)
                    .and_then(|prev| prev.started_at.clone())
                    .or_else(|| Some(now.to_string())),
                detail: None,
            };
            let is_new = !matches!(
                self.background_tasks.get(&item.id),
                Some(prev) if prev.status == BackgroundTaskStatus::Running
            );
            if self.background_tasks.get(&item.id) != Some(&record) {
                self.background_tasks
                    .insert(item.id.clone(), record.clone());
                self.background_dirty = true;
            }
            if is_new {
                events.push(SemanticEvent::BackgroundTaskDetached { task: record });
            }
        }

        // Settle previously running ACP-reported tasks no longer reported in `state_update.background`.
        // Skip locally-orchestrated child tasks managed via `upsert_background_task` / `orchestration.child_completed`.
        for (id, task) in &mut self.background_tasks {
            if task.status == BackgroundTaskStatus::Running
                && !live_ids.contains(id)
                && !self.orchestrated_task_ids.contains(id)
            {
                task.status = BackgroundTaskStatus::Completed;
                self.background_dirty = true;
                events.push(SemanticEvent::BackgroundTaskSettled {
                    task_id: id.clone(),
                    status: BackgroundTaskStatus::Completed,
                });
            }
        }

        // Prune tombstones once the upstream agent stops reporting the cancelled task ID.
        self.cancelled_background_ids
            .retain(|id| live_ids.contains(id));

        if detached_foreground && self.active_foreground.is_empty() {
            events.push(self.emit_tool_boundary());
        }

        events
    }

    fn handle_subagent_tool_event(&mut self, subagent_id: &str, now: &str) -> Vec<SemanticEvent> {
        let mut events = Vec::new();
        if subagent_id.trim().is_empty() {
            return events;
        }
        let task_id = format!("subagent:{subagent_id}");
        if self.cancelled_background_ids.contains(&task_id) {
            return events;
        }
        let is_explicit = self.explicit_subagent_task_ids.contains(&task_id);
        if let Some(existing) = self.background_tasks.get_mut(&task_id) {
            if existing.status != BackgroundTaskStatus::Running {
                existing.status = BackgroundTaskStatus::Running;
                if !is_explicit {
                    self.inferred_subagent_task_ids.insert(task_id.clone());
                }
                self.background_dirty = true;
                events.push(SemanticEvent::BackgroundTaskDetached {
                    task: existing.clone(),
                });
            }
        } else {
            let task = BackgroundTaskRecord {
                id: task_id.clone(),
                tool_call_id: None,
                title: subagent_id.to_string(),
                kind: BackgroundTaskKind::Subagent,
                status: BackgroundTaskStatus::Running,
                started_at: Some(now.to_string()),
                detail: None,
            };
            self.background_tasks.insert(task_id.clone(), task.clone());
            if !is_explicit {
                self.inferred_subagent_task_ids.insert(task_id);
            }
            self.background_dirty = true;
            events.push(SemanticEvent::BackgroundTaskDetached { task });
        }
        events
    }

    /// Structural background-task promotion (`PLG-28`):
    ///
    /// When the agent produces a new assistant reply (`saw_assistant_output_in_step`)
    /// and completes the LLM step (`UsageUpdate` / `TurnCompleted` / `StateUpdate(idle)`)
    /// while one or more tools started earlier remain `InProgress` (and NONE are
    /// `Pending` awaiting approval), those tools physically did not block the model
    /// and have transitioned to asynchronous background execution (e.g. `run_command`
    /// exceeding `WaitMsBeforeAsync` without `IsDaemon`). Promote them into detached
    /// `background_tasks` so `TD-002a` soft-yields the foreground composer to `Idle`
    /// without relying on brittle tool-name enumerations.
    fn promote_non_blocking_foreground_tools(&mut self, now: &str) -> Vec<SemanticEvent> {
        if self.active_foreground.is_empty()
            || self
                .active_foreground
                .values()
                .any(|tracker| tracker.status != ToolCallStatus::InProgress)
        {
            return Vec::new();
        }

        let mut events = Vec::new();
        let promoted = std::mem::take(&mut self.active_foreground);
        for (tool_call_id, tracker) in promoted {
            if self.cancelled_background_ids.contains(&tool_call_id) {
                continue;
            }
            let bg_kind = infer_kind_from_title_or_kind(
                &tracker.title.trim().to_ascii_lowercase(),
                tracker.kind.as_deref(),
            );
            self.background_tool_call_ids.insert(tool_call_id.clone());
            self.spoke_after_detach.insert(tool_call_id.clone());
            let task = BackgroundTaskRecord {
                id: tool_call_id.clone(),
                tool_call_id: Some(tool_call_id.clone()),
                title: tracker.title,
                kind: bg_kind,
                status: BackgroundTaskStatus::Running,
                started_at: Some(now.to_string()),
                detail: tracker.detail,
            };
            self.background_tasks.insert(task.id.clone(), task.clone());
            self.background_dirty = true;
            events.push(SemanticEvent::BackgroundTaskDetached { task });
        }
        events.push(self.emit_tool_boundary());
        events
    }

    fn handle_subagent_activity(
        &mut self,
        subagent_id: &str,
        description: Option<&str>,
        is_active: bool,
        status: Option<&str>,
        now: &str,
    ) -> Vec<SemanticEvent> {
        let mut events = Vec::new();
        if subagent_id.trim().is_empty() {
            return events;
        }
        let id = format!("subagent:{subagent_id}");
        self.inferred_subagent_task_ids.remove(&id);
        self.explicit_subagent_task_ids.insert(id.clone());
        if is_active {
            if self.cancelled_background_ids.contains(&id) {
                return events;
            }
            let task = BackgroundTaskRecord {
                id: id.clone(),
                tool_call_id: None,
                title: description
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(subagent_id)
                    .to_string(),
                kind: BackgroundTaskKind::Subagent,
                status: BackgroundTaskStatus::Running,
                started_at: Some(now.to_string()),
                detail: status.map(ToString::to_string),
            };
            if self.background_tasks.get(&id) != Some(&task) {
                self.background_tasks.insert(id, task.clone());
                self.background_dirty = true;
                events.push(SemanticEvent::BackgroundTaskDetached { task });
            }
        } else {
            self.cancelled_background_ids.remove(&id);
            if let Some(existing) = self.background_tasks.get_mut(&id) {
                let next_status = if status.map(|s| s.to_ascii_lowercase()).is_some_and(|s| {
                    s.contains("fail") || s.contains("error") || s.contains("cancel")
                }) {
                    BackgroundTaskStatus::Failed
                } else {
                    BackgroundTaskStatus::Completed
                };
                if existing.status != next_status {
                    existing.status = next_status;
                    self.background_dirty = true;
                    events.push(SemanticEvent::BackgroundTaskSettled {
                        task_id: id,
                        status: next_status,
                    });
                }
            }
        }
        events
    }

    /// Settles any lingering foreground tools on turn completion/cancellation while
    /// preserving detached background/scheduled/monitoring tasks across turns.
    pub fn on_turn_settled(&mut self, stop_reason: StopReason) -> Vec<SemanticEvent> {
        self.on_turn_settled_with_yield(stop_reason, false)
    }

    /// Settles lingering foreground tools on turn settlement; preserves inferred subagent tasks
    /// when `yielded_to_background == true` so soft-yield never marks active AGY subagents done (`P0-1`).
    pub fn on_turn_settled_with_yield(
        &mut self,
        stop_reason: StopReason,
        yielded_to_background: bool,
    ) -> Vec<SemanticEvent> {
        self.saw_assistant_output_in_step = false;
        let mut events = Vec::new();
        if !self.active_foreground.is_empty() {
            let terminal = if stop_reason == StopReason::Cancelled {
                ToolCallStatus::Failed
            } else {
                ToolCallStatus::Completed
            };
            let remaining = std::mem::take(&mut self.active_foreground);
            for (tcid, tracker) in remaining {
                let paths_vec: Vec<String> = tracker.touched_paths.iter().cloned().collect();
                self.batch_settled_ids.push(tcid.clone());
                self.batch_touched_paths.extend(tracker.touched_paths);
                self.batch_has_diffs |= tracker.has_diffs;
                events.push(SemanticEvent::ToolSettled {
                    tool_call_id: tcid,
                    class: ToolExecutionClass::Foreground,
                    status: terminal,
                    touched_paths: paths_vec,
                    has_diffs: tracker.has_diffs,
                });
            }
            events.push(self.emit_tool_boundary());
        } else if !self.batch_settled_ids.is_empty() {
            self.batch_settled_ids.clear();
            self.batch_touched_paths.clear();
            self.batch_has_diffs = false;
        }
        // Settle provider-inferred subagent background tasks (e.g. AGY flat-stream subagents)
        // when the enclosing `session/prompt` turn completes or is cancelled so they never leak
        // as phantom running tasks after `end_turn` (but preserve across soft background yields).
        if !yielded_to_background {
            let sub_terminal = if stop_reason == StopReason::Cancelled {
                BackgroundTaskStatus::Stopped
            } else {
                BackgroundTaskStatus::Completed
            };
            let inferred_ids: Vec<String> =
                self.inferred_subagent_task_ids.iter().cloned().collect();
            for task_id in inferred_ids {
                if let Some(task) = self.background_tasks.get_mut(&task_id) {
                    if task.status == BackgroundTaskStatus::Running {
                        task.status = sub_terminal;
                        self.background_dirty = true;
                        events.push(SemanticEvent::BackgroundTaskSettled {
                            task_id: task_id.clone(),
                            status: sub_terminal,
                        });
                    }
                }
                self.inferred_subagent_task_ids.remove(&task_id);
            }
        }
        events
    }

    /// Settles foreground tools and in-agent detached background tasks when the agent
    /// subprocess exits, while preserving externally orchestrated child sessions running
    /// in their own independent `ManagedSession`s.
    pub fn on_agent_disconnected(&mut self) -> Vec<SemanticEvent> {
        let mut events = self.on_turn_settled(StopReason::Cancelled);
        self.spoke_after_detach.clear();
        self.cancelled_background_ids.clear();
        self.explicit_subagent_task_ids.clear();
        for (id, task) in &mut self.background_tasks {
            if task.status == BackgroundTaskStatus::Running
                && !self.orchestrated_task_ids.contains(id)
            {
                task.status = BackgroundTaskStatus::Failed;
                self.background_dirty = true;
                events.push(SemanticEvent::BackgroundTaskSettled {
                    task_id: id.clone(),
                    status: BackgroundTaskStatus::Failed,
                });
            }
        }
        events
    }

    fn emit_tool_boundary(&mut self) -> SemanticEvent {
        let settled_tool_ids = std::mem::take(&mut self.batch_settled_ids);
        let touched_paths: Vec<String> = std::mem::take(&mut self.batch_touched_paths)
            .into_iter()
            .collect();
        let has_diffs = std::mem::take(&mut self.batch_has_diffs);
        SemanticEvent::ToolBoundaryReached {
            settled_tool_ids,
            touched_paths,
            has_diffs,
            active_background_count: self.active_background_count(),
        }
    }
}

fn collect_paths_and_diffs(
    locations: &[ToolCallLocation],
    content: &[ToolCallContent],
) -> (BTreeSet<String>, bool) {
    let mut paths = BTreeSet::new();
    let mut has_diffs = false;
    for loc in locations {
        if !loc.path.trim().is_empty() {
            paths.insert(loc.path.clone());
        }
    }
    for item in content {
        if let ToolCallContent::Diff { path, .. } = item {
            has_diffs = true;
            if !path.trim().is_empty() {
                paths.insert(path.clone());
            }
        }
    }
    (paths, has_diffs)
}

fn extract_background_detail(raw_input: Option<&Value>) -> Option<String> {
    let obj = raw_input?.as_object()?;
    if let Some(cron) = obj
        .get("CronExpression")
        .or_else(|| obj.get("cronExpression"))
        .or_else(|| obj.get("cron_expression"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return Some(format!("cron {cron}"));
    }
    if let Some(secs) = obj
        .get("DurationSeconds")
        .or_else(|| obj.get("durationSeconds"))
        .or_else(|| obj.get("delaySeconds"))
        .and_then(Value::as_u64)
    {
        return Some(format!("{secs}s timer"));
    }
    if let Some(cmd) = obj
        .get("CommandLine")
        .or_else(|| obj.get("command"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return Some(cmd.chars().take(80).collect());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn foreground_tool_batch_emits_opened_and_boundary_with_diffs() {
        let now = "2026-12-15T12:00:00Z";
        let mut agg = SemanticEventAggregator::default();

        let ev1 = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "tc_1".into(),
                title: "edit_file".into(),
                kind: Some("edit".into()),
                status: ToolCallStatus::InProgress,
                locations: vec![ToolCallLocation {
                    path: "src/main.rs".into(),
                    line: Some(10),
                }],
                content: vec![],
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        assert!(agg.has_active_foreground_tools());
        assert!(matches!(
            ev1[0],
            SemanticEvent::ToolBatchOpened {
                active_foreground_count: 1
            }
        ));

        let ev2 = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "tc_2".into(),
                title: "run_command".into(),
                kind: Some("execute".into()),
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        assert!(!ev2
            .iter()
            .any(|e| matches!(e, SemanticEvent::ToolBatchOpened { .. })));

        // Settle tc_1 -> still 1 foreground active, no boundary yet
        let ev3 = agg.observe_update(
            &ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id: "tc_1".into(),
                title: None,
                kind: None,
                status: Some(ToolCallStatus::Completed),
                locations: None,
                content: Some(vec![ToolCallContent::Diff {
                    path: "src/main.rs".into(),
                    old_text: Some("a".into()),
                    new_text: "b".into(),
                }]),
                raw_input: None,
                raw_output: None,
                terminal_meta_id: None,
                terminal_output_delta: None,
                terminal_exit_code: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        assert!(agg.has_active_foreground_tools());
        assert!(!ev3
            .iter()
            .any(|e| matches!(e, SemanticEvent::ToolBoundaryReached { .. })));

        // Settle tc_2 -> foreground drops to 0, emits ToolBoundaryReached with diff summary
        let ev4 = agg.observe_update(
            &ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id: "tc_2".into(),
                title: None,
                kind: None,
                status: Some(ToolCallStatus::Completed),
                locations: None,
                content: None,
                raw_input: None,
                raw_output: None,
                terminal_meta_id: None,
                terminal_output_delta: None,
                terminal_exit_code: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        assert!(!agg.has_active_foreground_tools());
        assert!(ev4.iter().any(|e| matches!(
            e,
            SemanticEvent::ToolBoundaryReached {
                settled_tool_ids,
                touched_paths,
                has_diffs: true,
                active_background_count: 0,
            } if settled_tool_ids == &vec!["tc_1".to_string(), "tc_2".to_string()]
                && touched_paths == &vec!["src/main.rs".to_string()]
        )));
    }

    #[test]
    fn background_schedule_and_daemon_never_block_foreground_or_turn_end() {
        let now = "2026-12-15T12:00:00Z";
        let mut agg = SemanticEventAggregator::default();

        // Antigravity schedule cron + daemon command + Claude Monitor
        let ev_sched = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "sched_1".into(),
                title: "schedule".into(),
                kind: None,
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: Some(json!({ "CronExpression": "*/5 * * * *", "Prompt": "check CI" })),
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        let ev_daemon = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "cmd_daemon".into(),
                title: "run_command".into(),
                kind: Some("execute".into()),
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: Some(json!({ "CommandLine": "npm run dev", "IsDaemon": true })),
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        let ev_monitor = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "mon_1".into(),
                title: "Monitor".into(),
                kind: None,
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );

        assert!(!agg.has_active_foreground_tools());
        assert_eq!(agg.active_background_count(), 3);
        assert!(ev_sched
            .iter()
            .any(|e| matches!(e, SemanticEvent::BackgroundTaskDetached { .. })));
        assert!(ev_daemon
            .iter()
            .any(|e| matches!(e, SemanticEvent::BackgroundTaskDetached { .. })));
        assert!(ev_monitor
            .iter()
            .any(|e| matches!(e, SemanticEvent::BackgroundTaskDetached { .. })));

        // Normal turn end preserves all 3 detached background tasks
        agg.on_turn_settled(StopReason::EndTurn);
        assert_eq!(agg.active_background_count(), 3);

        // Agent process crash settles background tasks to Failed
        let disc = agg.on_agent_disconnected();
        assert_eq!(agg.active_background_count(), 0);
        assert_eq!(
            disc.iter()
                .filter(|e| matches!(
                    e,
                    SemanticEvent::BackgroundTaskSettled {
                        status: BackgroundTaskStatus::Failed,
                        ..
                    }
                ))
                .count(),
            3
        );
    }

    #[test]
    fn acp_v2_state_update_detaches_foreground_tool_and_reaches_boundary() {
        let now = "2026-12-15T12:00:00Z";
        let mut agg = SemanticEventAggregator::default();

        agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "term_tc_1".into(),
                title: "cargo watch".into(),
                kind: Some("execute".into()),
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        assert!(agg.has_active_foreground_tools());

        let ev = agg.observe_update(
            &ParsedSessionUpdate::StateUpdate {
                state: Some("idle".into()),
                background: Some(vec![AcpBackgroundWorkItem {
                    kind: "terminal".into(),
                    id: "term_1".into(),
                    tool_call_id: Some("term_tc_1".into()),
                    title: Some("cargo watch".into()),
                }]),
            },
            now,
        );
        assert!(!agg.has_active_foreground_tools());
        assert_eq!(agg.active_background_count(), 1);
        assert!(ev.iter().any(|e| matches!(
            e,
            SemanticEvent::ToolBoundaryReached {
                active_background_count: 1,
                ..
            }
        )));
        assert!(ev.iter().any(|e| matches!(
            e,
            SemanticEvent::BackgroundWaitCandidate {
                active_background_count: 1,
            }
        )));
    }

    #[test]
    fn per_task_cancel_stops_only_target_background_task() {
        let now = "2026-12-26T00:00:00Z";
        let mut agg = SemanticEventAggregator::default();

        assert!(agg.upsert_background_task(BackgroundTaskRecord {
            id: "bg_a".into(),
            tool_call_id: Some("bg_a".into()),
            title: "timer A".into(),
            kind: BackgroundTaskKind::Timer,
            status: BackgroundTaskStatus::Running,
            started_at: Some(now.into()),
            detail: None,
        }));
        assert!(agg.upsert_background_task(BackgroundTaskRecord {
            id: "bg_b".into(),
            tool_call_id: None,
            title: "child B".into(),
            kind: BackgroundTaskKind::Subagent,
            status: BackgroundTaskStatus::Running,
            started_at: Some(now.into()),
            detail: None,
        }));
        assert!(agg.take_background_dirty());
        assert_eq!(agg.active_background_count(), 2);

        let stopped = agg
            .cancel_background_task("bg_a")
            .expect("bg_a should stop cleanly");
        assert_eq!(stopped.status, BackgroundTaskStatus::Stopped);
        assert!(agg.take_background_dirty());
        assert_eq!(agg.active_background_count(), 1);
        let remaining = agg.background_tasks_snapshot();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].id, "bg_b");

        // Cancelling an already-stopped task is a safe no-op returning None.
        assert!(agg.cancel_background_task("bg_a").is_none());
        assert!(!agg.take_background_dirty());

        // Stale ACP v2 StateUpdate / SubagentActivity frames must NOT resurrect a cancelled task (R2).
        let _ = agg.observe_update(
            &ParsedSessionUpdate::StateUpdate {
                state: Some("idle".into()),
                background: Some(vec![AcpBackgroundWorkItem {
                    kind: "timer".into(),
                    id: "bg_a".into(),
                    tool_call_id: Some("bg_a".into()),
                    title: Some("timer A".into()),
                }]),
            },
            now,
        );
        assert_eq!(agg.active_background_count(), 1);
        assert_eq!(agg.background_tasks_snapshot()[0].id, "bg_b");

        let _ = agg.observe_update(
            &ParsedSessionUpdate::SubagentActivity {
                subagent_id: "sub_1".into(),
                description: Some("worker".into()),
                is_active: true,
                status: None,
                tokens_used: None,
            },
            now,
        );
        assert!(agg.cancel_background_task("subagent:sub_1").is_some());
        let _ = agg.take_background_dirty();
        let resurr = agg.observe_update(
            &ParsedSessionUpdate::SubagentActivity {
                subagent_id: "sub_1".into(),
                description: Some("worker".into()),
                is_active: true,
                status: None,
                tokens_used: None,
            },
            now,
        );
        assert!(resurr.is_empty());
        assert_eq!(agg.active_background_count(), 1);
    }

    #[test]
    fn reconcile_v2_background_preserves_orchestrated_child_tasks() {
        let now = "2026-12-26T00:05:00Z";
        let mut agg = SemanticEventAggregator::default();

        assert!(agg.upsert_background_task(BackgroundTaskRecord {
            id: "sess-child-1".into(),
            tool_call_id: None,
            title: "Child Worker".into(),
            kind: BackgroundTaskKind::Subagent,
            status: BackgroundTaskStatus::Running,
            started_at: Some(now.into()),
            detail: None,
        }));
        let _ = agg.take_background_dirty();
        assert_eq!(agg.active_background_count(), 1);
        assert_eq!(agg.active_agent_background_count(), 0);

        // Orchestrated child sessions must NOT trigger parent soft-yield across UsageUpdate,
        // StateUpdate(idle), or TurnCompleted, nor be settled by ACP `state_update.background = []`.
        agg.on_turn_started();
        let _ = agg.observe_update(
            &ParsedSessionUpdate::AgentMessageChunk {
                text: "Parent reply".into(),
                message_id: None,
                phase: None,
                subagent_id: None,
            },
            now,
        );
        for update in [
            ParsedSessionUpdate::UsageUpdate {
                used: 100,
                size: 1000,
                cost_amount: None,
                cost_currency: None,
                effective_limit: None,
                turn_usage: Some(crate::acp::TokenUsage {
                    input_tokens: Some(50),
                    output_tokens: Some(50),
                    ..crate::acp::TokenUsage::default()
                }),
            },
            ParsedSessionUpdate::StateUpdate {
                state: Some("idle".into()),
                background: Some(vec![]),
            },
            ParsedSessionUpdate::TurnCompleted {
                stop_reason: StopReason::EndTurn,
                elapsed_ms: None,
                prompt_id: None,
                usage: None,
            },
        ] {
            let evs = agg.observe_update(&update, now);
            assert!(!evs.iter().any(|e| matches!(
                e,
                SemanticEvent::BackgroundWaitCandidate { .. }
                    | SemanticEvent::BackgroundTaskSettled { .. }
            )));
        }

        // Disconnecting the parent's own agent fails in-agent detached tools ONLY, keeping orchestrated child Running.
        let _ = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "in-agent-sched-1".into(),
                title: "schedule timer".into(),
                kind: Some("other".into()),
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: Some(serde_json::json!({ "tool": "schedule", "cron": "*/5 * * * *" })),
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        assert_eq!(agg.active_agent_background_count(), 1);
        let disc = agg.on_agent_disconnected();
        assert!(disc.iter().any(|e| matches!(
            e,
            SemanticEvent::BackgroundTaskSettled { task_id, status: BackgroundTaskStatus::Failed }
            if task_id == "in-agent-sched-1"
        )));
        assert_eq!(agg.active_background_count(), 1);
        assert_eq!(agg.background_tasks_snapshot()[0].id, "sess-child-1");
    }

    #[test]
    fn subagent_tool_calls_never_pollute_foreground_or_spam_background_tasks() {
        let now = "2026-12-31T16:30:00Z";
        let mut agg = SemanticEventAggregator::default();

        // Explicit standard ACP subagent announced via `subagent_update`.
        let _ = agg.observe_update(
            &ParsedSessionUpdate::SubagentUpdate {
                session_id: "std-sub-1".into(),
                title: Some("Standard Worker".into()),
                description: None,
                state: Some("running".into()),
                cwd: None,
            },
            now,
        );

        // 5 tool calls from an inferred AGY subagent + 3 from the explicit standard subagent.
        for i in 0..5 {
            let _ = agg.observe_update(
                &ParsedSessionUpdate::ToolCall {
                    tool_call_id: format!("4fe9b5d1-123e-4d54-b6f2-df6b3d67e931:call_{i}"),
                    title: format!("Read file {i}"),
                    kind: Some("read".into()),
                    status: ToolCallStatus::InProgress,
                    locations: vec![],
                    content: vec![],
                    raw_input: None,
                    raw_output: None,
                    is_background_meta: true,
                    subagent_id: Some("4fe9b5d1-123e-4d54-b6f2-df6b3d67e931".into()),
                },
                now,
            );
        }
        for i in 0..3 {
            let _ = agg.observe_update(
                &ParsedSessionUpdate::ToolCall {
                    tool_call_id: format!("std_tc_{i}"),
                    title: format!("Inspect {i}"),
                    kind: Some("read".into()),
                    status: ToolCallStatus::InProgress,
                    locations: vec![],
                    content: vec![],
                    raw_input: None,
                    raw_output: None,
                    is_background_meta: true,
                    subagent_id: Some("std-sub-1".into()),
                },
                now,
            );
        }

        // Foreground must stay completely clean, background_tasks consolidates to 1 per subagent,
        // and inferred AGY subagents MUST NOT count toward `active_agent_background_count()`
        // so they never trigger premature foreground soft-yield (`P0-1`).
        assert!(!agg.has_active_foreground_tools());
        assert_eq!(agg.active_background_count(), 2);
        assert_eq!(agg.active_agent_background_count(), 1);
        assert!(agg.background_tool_call_ids().is_empty());

        // Soft background yield preserves inferred subagent tasks (`P0-1`).
        let soft = agg.on_turn_settled_with_yield(StopReason::EndTurn, true);
        assert!(soft.is_empty());
        assert_eq!(agg.active_background_count(), 2);

        // On normal EndTurn, the inferred AGY subagent settles while the explicit ACP subagent stays Running.
        let settled = agg.on_turn_settled(StopReason::EndTurn);
        assert!(settled.iter().any(|e| matches!(
            e,
            SemanticEvent::BackgroundTaskSettled {
                task_id,
                status: BackgroundTaskStatus::Completed
            } if task_id == "subagent:4fe9b5d1-123e-4d54-b6f2-df6b3d67e931"
        )));
        assert_eq!(agg.active_background_count(), 1);
        assert_eq!(agg.background_tasks_snapshot()[0].id, "subagent:std-sub-1");

        // Subsequent turn activity from the same inferred AGY subagent cleanly reactivates it (`P0-1`).
        let reactivated = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "4fe9b5d1-123e-4d54-b6f2-df6b3d67e931:call_99".into(),
                title: "Read follow-up".into(),
                kind: Some("read".into()),
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: None,
                raw_output: None,
                is_background_meta: true,
                subagent_id: Some("4fe9b5d1-123e-4d54-b6f2-df6b3d67e931".into()),
            },
            now,
        );
        assert!(reactivated
            .iter()
            .any(|e| matches!(e, SemanticEvent::BackgroundTaskDetached { .. })));
        assert_eq!(agg.active_background_count(), 2);
        assert_eq!(agg.active_agent_background_count(), 1);
    }

    #[test]
    fn promotes_in_progress_async_command_when_agent_speaks_and_settles_step() {
        let now = "2027-01-01T00:56:00Z";
        let mut agg = SemanticEventAggregator::default();
        agg.on_turn_started();

        // 1. Narration before a synchronous tool call + UsageUpdate must NOT falsely promote.
        let _ = agg.observe_update(
            &ParsedSessionUpdate::AgentMessageChunk {
                text: "Starting command...".into(),
                message_id: None,
                phase: None,
                subagent_id: None,
            },
            now,
        );
        let _ = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "call_async_cmd".into(),
                title: "gh event listen --resource ...".into(),
                kind: Some("execute".into()),
                status: ToolCallStatus::InProgress,
                locations: vec![],
                content: vec![],
                raw_input: Some(serde_json::json!({
                    "CommandLine": "gh event listen ...",
                    "WaitMsBeforeAsync": 500
                })),
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        assert!(agg.has_active_foreground_tools());
        assert_eq!(agg.active_agent_background_count(), 0);

        // Usage update immediately after tool_call (before agent speaks again) must NOT promote.
        let pre_reply_evs = agg.observe_update(
            &ParsedSessionUpdate::UsageUpdate {
                used: 100,
                size: 1000,
                cost_amount: None,
                cost_currency: None,
                effective_limit: None,
                turn_usage: Some(crate::acp::TokenUsage {
                    input_tokens: Some(50),
                    output_tokens: Some(10),
                    ..crate::acp::TokenUsage::default()
                }),
            },
            now,
        );
        assert!(pre_reply_evs.is_empty());
        assert!(agg.has_active_foreground_tools());

        // 2. Permission transition Pending -> InProgress keeps tracking status accurately.
        let _ = agg.observe_update(
            &ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id: "call_async_cmd".into(),
                title: None,
                kind: None,
                status: Some(ToolCallStatus::Pending),
                locations: None,
                content: None,
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                terminal_output_delta: None,
                terminal_meta_id: None,
                terminal_exit_code: None,
                subagent_id: None,
            },
            now,
        );
        // Even if text arrived while Pending, Pending approval tool must NEVER be promoted.
        let _ = agg.observe_update(
            &ParsedSessionUpdate::AgentMessageChunk {
                text: "Waiting for approval".into(),
                message_id: None,
                phase: None,
                subagent_id: None,
            },
            now,
        );
        let pending_evs = agg.observe_update(
            &ParsedSessionUpdate::UsageUpdate {
                used: 120,
                size: 1000,
                cost_amount: None,
                cost_currency: None,
                effective_limit: None,
                turn_usage: Some(crate::acp::TokenUsage {
                    input_tokens: Some(60),
                    output_tokens: Some(12),
                    ..crate::acp::TokenUsage::default()
                }),
            },
            now,
        );
        assert!(pending_evs.is_empty());
        assert!(agg.has_active_foreground_tools());

        // Permission granted -> back to InProgress; command backgrounds after 500ms.
        let _ = agg.observe_update(
            &ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id: "call_async_cmd".into(),
                title: None,
                kind: None,
                status: Some(ToolCallStatus::InProgress),
                locations: None,
                content: None,
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                terminal_output_delta: None,
                terminal_meta_id: None,
                terminal_exit_code: None,
                subagent_id: None,
            },
            now,
        );
        // Immediately after Pending -> InProgress (before new assistant output), a stray
        // UsageUpdate must NOT falsely promote the tool.
        let post_grant_evs = agg.observe_update(
            &ParsedSessionUpdate::UsageUpdate {
                used: 150,
                size: 1000,
                cost_amount: None,
                cost_currency: None,
                effective_limit: None,
                turn_usage: Some(crate::acp::TokenUsage {
                    input_tokens: Some(70),
                    output_tokens: Some(15),
                    ..crate::acp::TokenUsage::default()
                }),
            },
            now,
        );
        assert!(post_grant_evs.is_empty());
        assert!(agg.has_active_foreground_tools());
        // Agent speaks after async background handoff and settles step with turnUsage.
        let _ = agg.observe_update(
            &ParsedSessionUpdate::AgentMessageChunk {
                text: "Listener is running in background.".into(),
                message_id: None,
                phase: None,
                subagent_id: None,
            },
            now,
        );
        let evs = agg.observe_update(
            &ParsedSessionUpdate::UsageUpdate {
                used: 200,
                size: 1000,
                cost_amount: None,
                cost_currency: None,
                effective_limit: None,
                turn_usage: Some(crate::acp::TokenUsage {
                    input_tokens: Some(100),
                    output_tokens: Some(20),
                    ..crate::acp::TokenUsage::default()
                }),
            },
            now,
        );
        assert!(!agg.has_active_foreground_tools());
        assert_eq!(agg.active_agent_background_count(), 1);
        assert!(agg.take_background_dirty());
        let bg = agg.background_tasks_snapshot();
        assert_eq!(bg.len(), 1);
        assert_eq!(bg[0].id, "call_async_cmd");
        assert_eq!(bg[0].kind, BackgroundTaskKind::Terminal);
        assert!(evs.iter().any(|e| matches!(
            e,
            SemanticEvent::BackgroundTaskDetached { task } if task.id == "call_async_cmd"
        )));
        assert!(evs.iter().any(|e| matches!(
            e,
            SemanticEvent::BackgroundWaitCandidate {
                active_background_count: 1
            }
        )));

        // 3. Later completion settles the promoted background task cleanly.
        let settle_evs = agg.observe_update(
            &ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id: "call_async_cmd".into(),
                title: None,
                kind: None,
                status: Some(ToolCallStatus::Completed),
                locations: None,
                content: None,
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                terminal_output_delta: None,
                terminal_meta_id: None,
                terminal_exit_code: None,
                subagent_id: None,
            },
            now,
        );
        assert_eq!(agg.active_agent_background_count(), 0);
        assert!(agg.take_background_dirty());
        assert!(settle_evs.iter().any(|e| matches!(
            e,
            SemanticEvent::BackgroundTaskSettled {
                task_id,
                status: BackgroundTaskStatus::Completed
            } if task_id == "call_async_cmd"
        )));
    }

    #[test]
    fn turn_completed_cancelled_does_not_promote_foreground_tool() {
        let mut agg = SemanticEventAggregator::default();
        let now = "2026-04-06T00:00:00Z";
        let _ = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "call_cancelled_cmd".into(),
                title: "cargo test".into(),
                kind: Some("execute".into()),
                status: ToolCallStatus::InProgress,
                locations: Vec::new(),
                content: Vec::new(),
                raw_input: Some(serde_json::json!({ "CommandLine": "cargo test" })),
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        let _ = agg.observe_update(
            &ParsedSessionUpdate::AgentMessageChunk {
                text: "Running tests...".into(),
                message_id: None,
                phase: None,
                subagent_id: None,
            },
            now,
        );
        let evs = agg.observe_update(
            &ParsedSessionUpdate::TurnCompleted {
                stop_reason: StopReason::Cancelled,
                usage: None,
                elapsed_ms: None,
                prompt_id: None,
            },
            now,
        );
        assert!(evs.is_empty());
        assert!(agg.has_active_foreground_tools());
        assert_eq!(agg.active_agent_background_count(), 0);
        assert!(agg.background_tool_call_ids().is_empty());
    }

    #[test]
    fn state_update_idle_with_explicit_v2_background_does_not_promote_foreground_tool() {
        let mut agg = SemanticEventAggregator::default();
        let now = "2026-04-06T00:00:00Z";
        let _ = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "call_fg_v2".into(),
                title: "build".into(),
                kind: Some("execute".into()),
                status: ToolCallStatus::InProgress,
                locations: Vec::new(),
                content: Vec::new(),
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        let _ = agg.observe_update(
            &ParsedSessionUpdate::AgentMessageChunk {
                text: "Still building".into(),
                message_id: None,
                phase: None,
                subagent_id: None,
            },
            now,
        );
        // Authoritative ACP v2 background: Some([]) must not be contradicted by fallback promotion.
        let evs = agg.observe_update(
            &ParsedSessionUpdate::StateUpdate {
                state: Some("idle".into()),
                background: Some(Vec::new()),
            },
            now,
        );
        assert!(evs.is_empty());
        assert!(agg.has_active_foreground_tools());
        assert_eq!(agg.active_agent_background_count(), 0);
    }

    #[test]
    fn parallel_pending_denied_does_not_promote_sibling_in_progress_tool() {
        let mut agg = SemanticEventAggregator::default();
        let now = "2026-04-06T00:00:00Z";
        let _ = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "tc_sync_running".into(),
                title: "cargo build".into(),
                kind: Some("execute".into()),
                status: ToolCallStatus::InProgress,
                locations: Vec::new(),
                content: Vec::new(),
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        let _ = agg.observe_update(
            &ParsedSessionUpdate::ToolCall {
                tool_call_id: "tc_pending_approval".into(),
                title: "rm temp".into(),
                kind: Some("execute".into()),
                status: ToolCallStatus::Pending,
                locations: Vec::new(),
                content: Vec::new(),
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                subagent_id: None,
            },
            now,
        );
        // Agent emits status text while tc_pending_approval is waiting on approval.
        let _ = agg.observe_update(
            &ParsedSessionUpdate::AgentMessageChunk {
                text: "Waiting for your approval...".into(),
                message_id: None,
                phase: None,
                subagent_id: None,
            },
            now,
        );
        // User denies tc_pending_approval -> Failed.
        let _ = agg.observe_update(
            &ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id: "tc_pending_approval".into(),
                title: None,
                kind: None,
                status: Some(ToolCallStatus::Failed),
                locations: None,
                content: None,
                raw_input: None,
                raw_output: None,
                is_background_meta: false,
                terminal_output_delta: None,
                terminal_meta_id: None,
                terminal_exit_code: None,
                subagent_id: None,
            },
            now,
        );
        // Subsequent UsageUpdate must NOT falsely promote tc_sync_running.
        let evs = agg.observe_update(
            &ParsedSessionUpdate::UsageUpdate {
                used: 180,
                size: 1000,
                cost_amount: None,
                cost_currency: None,
                effective_limit: None,
                turn_usage: Some(crate::acp::TokenUsage {
                    input_tokens: Some(80),
                    output_tokens: Some(15),
                    ..crate::acp::TokenUsage::default()
                }),
            },
            now,
        );
        assert!(evs.is_empty());
        assert!(agg.has_active_foreground_tools());
        assert_eq!(agg.active_agent_background_count(), 0);
    }
}
