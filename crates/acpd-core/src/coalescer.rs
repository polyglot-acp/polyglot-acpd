//! 16 ms transcript delta coalescing buffer preserving M4-H streaming budgets.

use std::time::{Duration, Instant};

use crate::hub::{SessionDelta, TranscriptDeltaOp, TranscriptEntry};
use crate::DEFAULT_DELTA_COALESCE_WINDOW_MS;

/// Coalesces high-frequency `TextAppend` and terminal-output `ToolCallPatch` operations
/// within a configurable window (default 16 ms) while preserving strict structural ordering
/// and immediate leading-edge delivery (0 ms first-token latency after idle).
#[derive(Debug)]
pub struct DeltaCoalescer {
    window: Duration,
    pending: Vec<TranscriptDeltaOp>,
    first_queued_at: Option<Instant>,
    last_flush_at: Option<Instant>,
}

impl Default for DeltaCoalescer {
    fn default() -> Self {
        Self::new(DEFAULT_DELTA_COALESCE_WINDOW_MS)
    }
}

impl DeltaCoalescer {
    pub fn new(window_ms: u32) -> Self {
        Self {
            window: Duration::from_millis(window_ms as u64),
            pending: Vec::new(),
            first_queued_at: None,
            last_flush_at: None,
        }
    }

    pub fn window_ms(&self) -> u32 {
        self.window.as_millis() as u32
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Drops any buffered operations without emitting a batch (e.g. on session disconnect).
    pub fn clear(&mut self) {
        self.pending.clear();
        self.first_queued_at = None;
        self.last_flush_at = None;
    }

    /// Pushes an operation into the coalescing buffer. Returns `true` if the batch should be
    /// flushed immediately (leading-edge after idle, structural state transition, or coalescing
    /// window elapsed).
    pub fn push(&mut self, op: TranscriptDeltaOp) -> bool {
        let now = Instant::now();
        let was_empty = self.pending.is_empty();
        if self.first_queued_at.is_none() {
            self.first_queued_at = Some(now);
        }

        // Leading-edge flush: if nothing is queued and at least one window has elapsed since
        // the previous flush, deliver the very first chunk immediately for ~0 ms TTFT.
        let leading_edge = was_empty
            && self
                .last_flush_at
                .map_or(true, |last| now.duration_since(last) >= self.window);

        let urgent = matches!(
            op,
            TranscriptDeltaOp::EntryAppend {
                entry: TranscriptEntry::AssistantMessage { .. }
                    | TranscriptEntry::Thought { .. }
                    | TranscriptEntry::ChildCompletion { .. },
            } | TranscriptDeltaOp::EntryFinalize { .. }
                | TranscriptDeltaOp::EntryUpdate { .. }
                | TranscriptDeltaOp::StatusUpdate { .. }
                | TranscriptDeltaOp::TitleUpdate { .. }
                | TranscriptDeltaOp::QueueReplace { .. }
                | TranscriptDeltaOp::AffinitiesReplace { .. }
                | TranscriptDeltaOp::SteerStateUpdate { .. }
                | TranscriptDeltaOp::BackgroundTasksReplace { .. }
                | TranscriptDeltaOp::SubagentsReplace { .. }
                | TranscriptDeltaOp::MainlineReset { .. }
                | TranscriptDeltaOp::MainlineUndoReset { .. }
                | TranscriptDeltaOp::SideBranchesReplace { .. }
                | TranscriptDeltaOp::BranchHandlesReplace { .. }
        );

        match (self.pending.last_mut(), &op) {
            (
                Some(TranscriptDeltaOp::TextAppend {
                    entry_id: prev_id,
                    field: prev_field,
                    delta: prev_delta,
                    is_streaming: prev_stream,
                }),
                TranscriptDeltaOp::TextAppend {
                    entry_id,
                    field,
                    delta,
                    is_streaming,
                },
            ) if prev_id == entry_id && prev_field == field => {
                prev_delta.push_str(delta);
                if is_streaming.is_some() {
                    *prev_stream = *is_streaming;
                }
            }
            (
                Some(TranscriptDeltaOp::ToolCallPatch {
                    entry_id: prev_eid,
                    tool_call_id: prev_tcid,
                    title: None,
                    kind: None,
                    status: None,
                    locations: None,
                    content: None,
                    raw_input: None,
                    raw_output: None,
                    terminal_output_delta: Some(prev_term),
                    terminal_meta_id: prev_mid,
                    terminal_exit_code: None,
                }),
                TranscriptDeltaOp::ToolCallPatch {
                    entry_id,
                    tool_call_id,
                    title: None,
                    kind: None,
                    status: None,
                    locations: None,
                    content: None,
                    raw_input: None,
                    raw_output: None,
                    terminal_output_delta: Some(next_term),
                    terminal_meta_id: next_mid,
                    terminal_exit_code: None,
                },
            ) if prev_eid == entry_id && prev_tcid == tool_call_id && prev_mid == next_mid => {
                prev_term.push_str(next_term);
            }
            _ => {
                self.pending.push(op);
            }
        }

        leading_edge || urgent || self.should_flush(now)
    }

    pub fn should_flush(&self, now: Instant) -> bool {
        if self.pending.is_empty() {
            return false;
        }
        if self.pending.len() >= 64 {
            return true;
        }
        self.first_queued_at
            .is_some_and(|t| now.duration_since(t) >= self.window)
    }

    /// Drains pending operations into a [`SessionDelta`] batch, if non-empty.
    pub fn flush(&mut self, session_id: &str, seq: u64) -> Option<SessionDelta> {
        if self.pending.is_empty() {
            return None;
        }
        self.first_queued_at = None;
        self.last_flush_at = Some(Instant::now());
        let ops = std::mem::take(&mut self.pending);
        Some(SessionDelta {
            session_id: session_id.to_string(),
            seq,
            coalesce_window_ms: self.window_ms(),
            ops,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesces_consecutive_text_appends() {
        let mut coalescer = DeltaCoalescer::new(16);
        coalescer.push(TranscriptDeltaOp::TextAppend {
            entry_id: "msg_1".to_string(),
            field: "text".to_string(),
            delta: "Hello ".to_string(),
            is_streaming: Some(true),
        });
        coalescer.push(TranscriptDeltaOp::TextAppend {
            entry_id: "msg_1".to_string(),
            field: "text".to_string(),
            delta: "world!".to_string(),
            is_streaming: Some(true),
        });

        let batch = coalescer.flush("sess-1", 7).expect("batch");
        assert_eq!(batch.seq, 7);
        assert_eq!(batch.coalesce_window_ms, 16);
        assert_eq!(batch.ops.len(), 1);
        match &batch.ops[0] {
            TranscriptDeltaOp::TextAppend { delta, .. } => assert_eq!(delta, "Hello world!"),
            other => panic!("unexpected op {other:?}"),
        }
    }

    #[test]
    fn leading_edge_flushes_immediately_then_coalesces_burst() {
        let mut coalescer = DeltaCoalescer::new(50);
        // First token after idle triggers immediate leading-edge flush.
        assert!(coalescer.push(TranscriptDeltaOp::TextAppend {
            entry_id: "msg_1".to_string(),
            field: "text".to_string(),
            delta: "first".to_string(),
            is_streaming: Some(true),
        }));
        let first = coalescer.flush("sess-1", 1).expect("first batch");
        assert_eq!(first.ops.len(), 1);

        // Immediate follow-up tokens within the 50 ms window buffer and coalesce.
        assert!(!coalescer.push(TranscriptDeltaOp::TextAppend {
            entry_id: "msg_1".to_string(),
            field: "text".to_string(),
            delta: " second".to_string(),
            is_streaming: Some(true),
        }));
        assert!(!coalescer.push(TranscriptDeltaOp::TextAppend {
            entry_id: "msg_1".to_string(),
            field: "text".to_string(),
            delta: " third".to_string(),
            is_streaming: Some(true),
        }));

        // Urgent structural finalize flushes immediately.
        assert!(coalescer.push(TranscriptDeltaOp::EntryFinalize {
            entry_id: "msg_1".to_string(),
            completed_at: None,
            is_streaming: false,
            exit_code: None,
            duration_ms: None,
            turn_usage: None,
            turn_duration_ms: None,
        }));
        let second = coalescer.flush("sess-1", 2).expect("second batch");
        assert_eq!(second.ops.len(), 2);
        match &second.ops[0] {
            TranscriptDeltaOp::TextAppend { delta, .. } => assert_eq!(delta, " second third"),
            other => panic!("unexpected op {other:?}"),
        }
    }
}
