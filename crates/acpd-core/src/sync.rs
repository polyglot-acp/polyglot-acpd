//! Application-layer Sync Protocol primitives for `acpd-core`:
//! - Bounded per-session [`DeltaRingBuffer`] supporting `fromSeq` catch-up replay and snapshot fallback
//! - Bounded [`IdempotencyWindow`] preventing duplicate prompt execution on weak-network retries

use std::collections::{HashSet, VecDeque};

use serde_json::Value;

use crate::hub::{SessionDelta, TranscriptDeltaOp, TranscriptEntry};

const DEFAULT_DELTA_RING_CAPACITY: usize = 256;
/// Hard per-session memory ceiling (4 MiB) for retained delta batches so large
/// diffs or terminal output storms cannot bloat Rust RAM across idle sessions.
const DEFAULT_DELTA_RING_MAX_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_IDEMPOTENCY_CAPACITY: usize = 512;

fn estimate_value_bytes(val: &Value) -> usize {
    match val {
        Value::Null | Value::Bool(_) => 8,
        Value::Number(_) => 16,
        Value::String(s) => 24 + s.len(),
        Value::Array(arr) => 24 + arr.iter().map(estimate_value_bytes).sum::<usize>(),
        Value::Object(map) => {
            32 + map
                .iter()
                .map(|(k, v)| 24 + k.len() + estimate_value_bytes(v))
                .sum::<usize>()
        }
    }
}

fn estimate_entry_bytes(entry: &TranscriptEntry) -> usize {
    match entry {
        TranscriptEntry::UserPrompt {
            id,
            text,
            attachments,
            ..
        } => {
            64 + id.len()
                + text.len()
                + attachments
                    .iter()
                    .map(|a| 48 + a.display_name.len() + a.path.as_deref().map_or(0, str::len))
                    .sum::<usize>()
        }
        TranscriptEntry::AssistantMessage {
            id,
            text,
            landed_trace,
            ..
        } => {
            64 + id.len()
                + text.len()
                + landed_trace.iter().map(estimate_entry_bytes).sum::<usize>()
        }
        TranscriptEntry::Thought { id, text, .. } => 64 + id.len() + text.len(),
        TranscriptEntry::ProviderHandoff {
            id,
            to_agent_name,
            summary_note,
            ..
        } => 64 + id.len() + to_agent_name.len() + summary_note.as_deref().map_or(0, str::len),
        TranscriptEntry::LocalShell {
            id,
            command,
            stdout,
            stderr,
            ..
        } => 96 + id.len() + command.len() + stdout.len() + stderr.len(),
        TranscriptEntry::ToolCall {
            id,
            tool_call_id,
            title,
            raw_input,
            raw_output,
            content,
            ..
        } => {
            128 + id.len()
                + tool_call_id.len()
                + title.len()
                + raw_input.as_ref().map_or(0, estimate_value_bytes)
                + raw_output.as_ref().map_or(0, estimate_value_bytes)
                + content.len() * 128
        }
        TranscriptEntry::Compaction {
            id, summary, error, ..
        } => {
            96 + id.len()
                + summary.as_ref().map_or(0, String::len)
                + error.as_ref().map_or(0, String::len)
        }
        TranscriptEntry::ChildCompletion {
            id,
            child_session_id,
            child_title,
            source_node_id,
            summary,
            error,
            ..
        } => {
            112 + id.len()
                + child_session_id.len()
                + child_title.as_ref().map_or(0, String::len)
                + source_node_id.len()
                + summary.as_ref().map_or(0, String::len)
                + error.as_ref().map_or(0, String::len)
        }
    }
}

fn estimate_op_bytes(op: &TranscriptDeltaOp) -> usize {
    match op {
        TranscriptDeltaOp::EntryAppend { entry } => 32 + estimate_entry_bytes(entry),
        TranscriptDeltaOp::EntryUpdate { entry_id, entry } => {
            32 + entry_id.len() + estimate_entry_bytes(entry)
        }
        TranscriptDeltaOp::TextAppend {
            entry_id,
            field,
            delta,
            ..
        } => 48 + entry_id.len() + field.len() + delta.len(),
        TranscriptDeltaOp::EntryFinalize { entry_id, .. } => 64 + entry_id.len(),
        TranscriptDeltaOp::ToolCallPatch {
            entry_id,
            tool_call_id,
            title,
            kind,
            content,
            raw_input,
            raw_output,
            terminal_output_delta,
            ..
        } => {
            96 + entry_id.len()
                + tool_call_id.len()
                + title.as_deref().map_or(0, str::len)
                + kind.as_deref().map_or(0, str::len)
                + content.as_ref().map_or(0, |c| c.len() * 128)
                + raw_input.as_ref().map_or(0, estimate_value_bytes)
                + raw_output.as_ref().map_or(0, estimate_value_bytes)
                + terminal_output_delta.as_deref().map_or(0, str::len)
        }
        TranscriptDeltaOp::PlanReplace { entries } => {
            32 + entries.iter().map(|e| 32 + e.content.len()).sum::<usize>()
        }
        TranscriptDeltaOp::GoalUpdate { .. } => 128,
        TranscriptDeltaOp::UsageUpdate { .. } => 64,
        TranscriptDeltaOp::ConfigOptionsReplace { config_options } => {
            32 + config_options.len() * 96
        }
        TranscriptDeltaOp::CommandsReplace { commands } => 32 + commands.len() * 64,
        TranscriptDeltaOp::StatusUpdate { detail, .. } => {
            48 + detail.as_deref().map_or(0, str::len)
        }
        TranscriptDeltaOp::TitleUpdate { title } => 32 + title.len(),
        TranscriptDeltaOp::QueueReplace { queued_prompts, .. } => {
            32 + queued_prompts
                .iter()
                .map(|q| 64 + q.id.len() + q.text.len())
                .sum::<usize>()
        }
        TranscriptDeltaOp::AffinitiesReplace {
            provider_affinities,
            ..
        } => 32 + provider_affinities.len() * 64,
        TranscriptDeltaOp::SteerStateUpdate {
            buffered_prompts, ..
        } => {
            32 + buffered_prompts
                .iter()
                .map(|q| 64 + q.id.len() + q.text.len())
                .sum::<usize>()
        }
        TranscriptDeltaOp::BackgroundTasksReplace { tasks } => {
            32 + tasks
                .iter()
                .map(|t| 64 + t.id.len() + t.title.len())
                .sum::<usize>()
        }
        TranscriptDeltaOp::SubagentsReplace { subagents } => {
            32 + subagents
                .iter()
                .map(|s| {
                    64 + s.id.len()
                        + s.title.as_deref().map_or(0, str::len)
                        + s.description.as_deref().map_or(0, str::len)
                        + s.parent_tool_call_id.as_deref().map_or(0, str::len)
                        + s.cwd.as_deref().map_or(0, str::len)
                })
                .sum::<usize>()
        }
        TranscriptDeltaOp::MainlineReset {
            anchor_entry_id,
            detached_entry_ids,
            detached_branch_ids,
            ..
        } => {
            64 + anchor_entry_id.len()
                + detached_entry_ids
                    .iter()
                    .map(|s| 24 + s.len())
                    .sum::<usize>()
                + detached_branch_ids
                    .iter()
                    .map(|s| 24 + s.len())
                    .sum::<usize>()
        }
        TranscriptDeltaOp::MainlineUndoReset {
            restored_entry_ids,
            restored_branch_ids,
            ..
        } => {
            64 + restored_entry_ids
                .iter()
                .map(|s| 24 + s.len())
                .sum::<usize>()
                + restored_branch_ids
                    .iter()
                    .map(|s| 24 + s.len())
                    .sum::<usize>()
        }
        TranscriptDeltaOp::SideBranchesReplace { side_branches } => {
            32 + side_branches
                .iter()
                .map(|b| {
                    96 + b.branch_id.len() + b.anchor_entry_id.len() + b.agent_profile_id.len()
                })
                .sum::<usize>()
        }
        TranscriptDeltaOp::BranchHandlesReplace { branch_handles } => {
            32 + branch_handles
                .iter()
                .map(|h| 96 + h.branch_id.len() + h.agent_profile_id.len() + h.acp_session_id.len())
                .sum::<usize>()
        }
    }
}

fn estimate_delta_bytes(delta: &SessionDelta) -> usize {
    48 + delta.session_id.len() + delta.ops.iter().map(estimate_op_bytes).sum::<usize>()
}

/// Decision produced when a subscriber requests catch-up starting after `from_seq`.
#[derive(Debug, PartialEq)]
pub enum ReplayDecision {
    /// Subscriber already has the latest sequence number.
    UpToDate,
    /// Contiguous missed deltas (`from_seq + 1 ..= latest_seq`) available in the ring buffer.
    Deltas(Vec<SessionDelta>),
    /// Requested `from_seq` is outside retained history (or invalid); send a full `session.snapshot`.
    NeedSnapshot,
}

/// Bounded in-memory ring buffer retaining recent [`SessionDelta`] batches for a single session,
/// capped by both batch count and estimated heap bytes.
#[derive(Debug)]
pub struct DeltaRingBuffer {
    capacity: usize,
    max_bytes: usize,
    total_bytes: usize,
    entries: VecDeque<(SessionDelta, usize)>,
    latest_seq: u64,
}

impl Default for DeltaRingBuffer {
    fn default() -> Self {
        Self::with_limits(DEFAULT_DELTA_RING_CAPACITY, DEFAULT_DELTA_RING_MAX_BYTES)
    }
}

impl DeltaRingBuffer {
    pub fn new(capacity: usize) -> Self {
        Self::with_limits(capacity, DEFAULT_DELTA_RING_MAX_BYTES)
    }

    pub fn with_limits(capacity: usize, max_bytes: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            max_bytes: max_bytes.max(1024),
            total_bytes: 0,
            entries: VecDeque::new(),
            latest_seq: 0,
        }
    }

    pub fn latest_seq(&self) -> u64 {
        self.latest_seq
    }

    pub fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    /// Releases all retained delta batches to free RAM while keeping `latest_seq` intact so
    /// subsequent catch-up requests fall back cleanly to `NeedSnapshot`.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.total_bytes = 0;
    }

    /// Appends a newly emitted [`SessionDelta`], evicting the oldest entries when count or byte
    /// budgets are exceeded.
    pub fn push(&mut self, delta: SessionDelta) {
        if delta.seq > self.latest_seq {
            self.latest_seq = delta.seq;
        }
        let bytes = estimate_delta_bytes(&delta);
        if bytes > self.max_bytes {
            // Single batch exceeds the byte budget; drop retained ring so catch-up sends snapshot.
            self.entries.clear();
            self.total_bytes = 0;
            return;
        }
        while self.entries.len() >= self.capacity
            || (!self.entries.is_empty() && self.total_bytes.saturating_add(bytes) > self.max_bytes)
        {
            if let Some((_, evicted_bytes)) = self.entries.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(evicted_bytes);
            }
        }
        self.total_bytes = self.total_bytes.saturating_add(bytes);
        self.entries.push_back((delta, bytes));
    }

    /// Computes how to synchronize a client whose last applied sequence number is `from_seq`.
    pub fn replay_since(&self, from_seq: u64) -> ReplayDecision {
        if from_seq > self.latest_seq {
            return ReplayDecision::NeedSnapshot;
        }
        if from_seq == self.latest_seq {
            return ReplayDecision::UpToDate;
        }
        let Some((first, _)) = self.entries.front() else {
            return ReplayDecision::NeedSnapshot;
        };
        // Need contiguous sequence starting at `from_seq + 1`.
        if from_seq + 1 < first.seq {
            return ReplayDecision::NeedSnapshot;
        }
        let missed: Vec<SessionDelta> = self
            .entries
            .iter()
            .filter(|(d, _)| d.seq > from_seq)
            .map(|(d, _)| d.clone())
            .collect();
        if missed.first().is_some_and(|d| d.seq == from_seq + 1) {
            ReplayDecision::Deltas(missed)
        } else {
            ReplayDecision::NeedSnapshot
        }
    }
}

/// Bounded FIFO deduplication window for `clientMessageId` / `Envelope.id` idempotency.
#[derive(Debug)]
pub struct IdempotencyWindow {
    capacity: usize,
    order: VecDeque<String>,
    seen: HashSet<String>,
}

impl Default for IdempotencyWindow {
    fn default() -> Self {
        Self::new(DEFAULT_IDEMPOTENCY_CAPACITY)
    }
}

impl IdempotencyWindow {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            order: VecDeque::new(),
            seen: HashSet::new(),
        }
    }

    /// Records `key` if unseen. Returns `true` for a fresh key and `false` for a duplicate.
    pub fn check_and_record(&mut self, key: &str) -> bool {
        let trimmed = key.trim();
        if trimmed.is_empty() {
            return true;
        }
        if self.seen.contains(trimmed) {
            return false;
        }
        if self.order.len() >= self.capacity {
            if let Some(evicted) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }
        let owned = trimmed.to_string();
        self.seen.insert(owned.clone());
        self.order.push_back(owned);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(seq: u64) -> SessionDelta {
        SessionDelta {
            session_id: "s1".to_string(),
            seq,
            coalesce_window_ms: 16,
            ops: Vec::new(),
        }
    }

    #[test]
    fn ring_buffer_replays_contiguous_tail_and_falls_back_on_eviction() {
        let mut ring = DeltaRingBuffer::new(3);
        ring.push(delta(1));
        ring.push(delta(2));
        ring.push(delta(3));

        assert_eq!(ring.replay_since(3), ReplayDecision::UpToDate);
        match ring.replay_since(1) {
            ReplayDecision::Deltas(list) => {
                let seqs: Vec<u64> = list.iter().map(|d| d.seq).collect();
                assert_eq!(seqs, vec![2, 3]);
            }
            other => panic!("expected Deltas, got {other:?}"),
        }

        // Evict seq 1 -> now holds [2, 3, 4]. Asking fromSeq=0 cannot be satisfied contiguously.
        ring.push(delta(4));
        assert_eq!(ring.replay_since(0), ReplayDecision::NeedSnapshot);
        match ring.replay_since(1) {
            ReplayDecision::Deltas(list) => {
                let seqs: Vec<u64> = list.iter().map(|d| d.seq).collect();
                assert_eq!(seqs, vec![2, 3, 4]);
            }
            other => panic!("expected Deltas, got {other:?}"),
        }
        // Future/invalid fromSeq forces snapshot resync.
        assert_eq!(ring.replay_since(99), ReplayDecision::NeedSnapshot);
    }

    #[test]
    fn ring_buffer_enforces_byte_budget_and_falls_back_to_snapshot() {
        let mut ring = DeltaRingBuffer::with_limits(64, 2048);
        let mk_big = |seq: u64, size: usize| SessionDelta {
            session_id: "s1".to_string(),
            seq,
            coalesce_window_ms: 16,
            ops: vec![TranscriptDeltaOp::TextAppend {
                entry_id: "e1".to_string(),
                field: "text".to_string(),
                delta: "x".repeat(size),
                is_streaming: Some(true),
            }],
        };

        ring.push(mk_big(1, 700));
        ring.push(mk_big(2, 700));
        assert!(ring.total_bytes() <= 2048);
        // Third 700-byte delta exceeds 2048 bytes -> evicts seq 1.
        ring.push(mk_big(3, 700));
        assert!(ring.total_bytes() <= 2048);
        assert_eq!(ring.replay_since(0), ReplayDecision::NeedSnapshot);
        match ring.replay_since(1) {
            ReplayDecision::Deltas(list) => {
                let seqs: Vec<u64> = list.iter().map(|d| d.seq).collect();
                assert_eq!(seqs, vec![2, 3]);
            }
            other => panic!("expected Deltas [2, 3], got {other:?}"),
        }

        // Single oversized delta (> max_bytes) clears the ring cleanly and preserves latest_seq.
        ring.push(mk_big(4, 3000));
        assert_eq!(ring.total_bytes(), 0);
        assert_eq!(ring.latest_seq(), 4);
        assert_eq!(ring.replay_since(3), ReplayDecision::NeedSnapshot);
        assert_eq!(ring.replay_since(4), ReplayDecision::UpToDate);
    }

    #[test]
    fn idempotency_window_deduplicates_and_evicts_oldest() {
        let mut win = IdempotencyWindow::new(2);
        assert!(win.check_and_record("msg-a"));
        assert!(!win.check_and_record("msg-a"));
        assert!(win.check_and_record("msg-b"));
        assert!(win.check_and_record("msg-c"));
        // msg-a evicted after window size 2
        assert!(win.check_and_record("msg-a"));
    }
}
