//! Linear mainline reset, undo, and side-branch state transitions (ADR 0007).

use crate::hub::{
    BranchHandleStatus, SideBranchRecord, SideBranchStatus, SideBranchSummaryIndex,
    TranscriptDeltaOp, TranscriptEntry,
};

use super::{
    entry_branch_id, entry_id_of, entry_is_detached, entry_searchable_text, set_entry_detached,
    SessionState,
};

/// Default character threshold below which a single-turn side-branch reply
/// inserts directly onto `main` without secondary summarization (ADR 0007).
pub const DEFAULT_BRANCH_DIRECT_INSERT_MAX_CHARS: usize = 1_500;

/// Resolves the direct-insert character threshold from explicit override or
/// `POLYGLOT_BRANCH_DIRECT_INSERT_MAX_CHARS` env var.
pub fn resolve_direct_insert_max_chars(override_chars: Option<usize>) -> usize {
    if let Some(v) = override_chars {
        return v.max(1);
    }
    std::env::var("POLYGLOT_BRANCH_DIRECT_INSERT_MAX_CHARS")
        .ok()
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(DEFAULT_BRANCH_DIRECT_INSERT_MAX_CHARS)
}

/// Saved pre-reset snapshot allowing lossless `session.mainline.undo_reset` (ADR 0007).
#[derive(Debug, Clone, PartialEq)]
pub struct MainlineResetUndoSnapshot {
    pub previous_epoch: u64,
    pub reset_epoch: u64,
    pub detached_entry_ids: Vec<String>,
    pub detached_branch_previous_statuses: Vec<(String, SideBranchStatus)>,
}

/// Summary returned by [`SessionState::reset_mainline`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MainlineResetOutcome {
    pub previous_epoch: u64,
    pub mainline_epoch: u64,
    pub detached_entry_ids: Vec<String>,
    pub detached_branch_ids: Vec<String>,
    pub invalidated_handle_keys: Vec<String>,
}

/// Summary returned by [`SessionState::undo_mainline_reset`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MainlineUndoOutcome {
    pub restored_epoch: u64,
    pub mainline_epoch: u64,
    pub restored_entry_ids: Vec<String>,
    pub restored_branch_ids: Vec<String>,
}

/// Summary returned by [`SessionState::land_side_branch`].
#[derive(Debug, Clone, PartialEq)]
pub struct BranchLandOutcome {
    pub summary_entry: TranscriptEntry,
    pub summary_entry_id: String,
    pub direct_inserted: bool,
    pub agent_profile_id: String,
    pub ops: Vec<TranscriptDeltaOp>,
}

/// Summary returned by [`SessionState::prune_side_branch`].
#[derive(Debug, Clone, PartialEq)]
pub struct BranchPruneOutcome {
    pub agent_profile_id: String,
    pub detached_entry_ids: Vec<String>,
    pub ops: Vec<TranscriptDeltaOp>,
}

/// Result returned by [`SessionState::peek_branch`].
#[derive(Debug, Clone, PartialEq)]
pub struct BranchPeekData {
    pub mainline_epoch: u64,
    pub mainline_delta: Vec<TranscriptEntry>,
    pub sibling_summaries: Vec<SideBranchSummaryIndex>,
}

impl SessionState {
    /// Refreshes header counters (`entry_count`, `mainline_epoch`, `active_branch_count`)
    /// from the active non-detached entries and side branches.
    pub fn refresh_branch_header_fields(&mut self) {
        self.header.mainline_epoch = self.mainline_epoch;
        self.header.entry_count = self
            .entries
            .iter()
            .filter(|e| !entry_is_detached(e) && entry_branch_id(e).is_none())
            .count() as u64;
        self.header.active_branch_count = self
            .side_branches
            .iter()
            .filter(|b| b.status == SideBranchStatus::Active)
            .count() as u32;
    }

    /// Resets the canonical mainline back to `anchor_entry_id` (inclusive), cascading
    /// `detached` tombstones across all subsequent mainline entries and any side branches
    /// anchored to detached entries, incrementing `mainline_epoch`, and invalidating any
    /// epoch-scoped `branch_handles` from prior epochs (ADR 0007).
    pub fn reset_mainline(
        &mut self,
        anchor_entry_id: &str,
        now: &str,
    ) -> Option<MainlineResetOutcome> {
        let anchor_pos = self.entries.iter().position(|e| {
            entry_id_of(e) == anchor_entry_id
                && !entry_is_detached(e)
                && entry_branch_id(e).is_none()
        })?;

        let previous_epoch = self.mainline_epoch;
        let new_epoch = previous_epoch.saturating_add(1);
        let mut detached_entry_ids = Vec::new();
        let mut detached_entry_set = std::collections::HashSet::new();

        for entry in self.entries.iter_mut().skip(anchor_pos + 1) {
            if !entry_is_detached(entry) && entry_branch_id(entry).is_none() {
                let eid = entry_id_of(entry).to_string();
                set_entry_detached(entry, true, Some(new_epoch));
                detached_entry_set.insert(eid.clone());
                detached_entry_ids.push(eid);
            }
        }

        let mut detached_branch_ids = Vec::new();
        let mut detached_branch_prev = Vec::new();
        let mut detached_branch_set = std::collections::HashSet::new();
        for branch in &mut self.side_branches {
            if branch.status != SideBranchStatus::Detached
                && detached_entry_set.contains(&branch.anchor_entry_id)
            {
                detached_branch_prev.push((branch.branch_id.clone(), branch.status));
                branch.status = SideBranchStatus::Detached;
                branch.detached_at_epoch = Some(new_epoch);
                branch.updated_at = Some(now.to_string());
                detached_branch_set.insert(branch.branch_id.clone());
                detached_branch_ids.push(branch.branch_id.clone());
            }
        }

        // Also cascade detached tombstones onto entries belonging to detached side branches.
        if !detached_branch_set.is_empty() {
            for entry in &mut self.entries {
                if !entry_is_detached(entry) {
                    if let Some(bid) = entry_branch_id(entry) {
                        if detached_branch_set.contains(bid) {
                            let eid = entry_id_of(entry).to_string();
                            set_entry_detached(entry, true, Some(new_epoch));
                            detached_entry_ids.push(eid);
                        }
                    }
                }
            }
        }

        let mut invalidated_handle_keys = Vec::new();
        for handle in &mut self.branch_handles {
            if handle.status == BranchHandleStatus::Active
                && (handle.mainline_epoch < new_epoch
                    || detached_branch_set.contains(&handle.branch_id))
            {
                handle.status = BranchHandleStatus::Invalidated;
                invalidated_handle_keys.push(format!(
                    "{}:{}:{}",
                    handle.branch_id, handle.agent_profile_id, handle.mainline_epoch
                ));
            }
        }

        self.mainline_epoch = new_epoch;
        self.header.updated_at = Some(now.to_string());
        self.last_reset_undo = Some(MainlineResetUndoSnapshot {
            previous_epoch,
            reset_epoch: new_epoch,
            detached_entry_ids: detached_entry_ids.clone(),
            detached_branch_previous_statuses: detached_branch_prev,
        });
        self.refresh_branch_header_fields();

        Some(MainlineResetOutcome {
            previous_epoch,
            mainline_epoch: new_epoch,
            detached_entry_ids,
            detached_branch_ids,
            invalidated_handle_keys,
        })
    }

    /// Reverses the most recent `reset_mainline` operation using retained `detached` tombstones.
    pub fn undo_mainline_reset(&mut self, now: &str) -> Option<MainlineUndoOutcome> {
        let undo = self.last_reset_undo.take()?;
        let entry_set: std::collections::HashSet<&str> =
            undo.detached_entry_ids.iter().map(String::as_str).collect();
        for entry in &mut self.entries {
            if entry_set.contains(entry_id_of(entry)) {
                set_entry_detached(entry, false, None);
            }
        }
        let mut restored_branch_ids = Vec::new();
        for (bid, prev_status) in undo.detached_branch_previous_statuses {
            if let Some(branch) = self.side_branches.iter_mut().find(|b| b.branch_id == bid) {
                branch.status = prev_status;
                branch.detached_at_epoch = None;
                branch.updated_at = Some(now.to_string());
                restored_branch_ids.push(bid);
            }
        }
        // Advance epoch forward rather than reusing a previously invalidated epoch so stale
        // upstream provider handles never silently resume with diverged server state.
        let new_epoch = self.mainline_epoch.saturating_add(1);
        self.mainline_epoch = new_epoch;
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();

        Some(MainlineUndoOutcome {
            restored_epoch: undo.previous_epoch,
            mainline_epoch: new_epoch,
            restored_entry_ids: undo.detached_entry_ids,
            restored_branch_ids,
        })
    }

    /// Registers a new attached side branch anchored at `anchor_entry_id` (ADR 0007 M2).
    pub fn create_side_branch(
        &mut self,
        branch_id: String,
        anchor_entry_id: String,
        agent_profile_id: String,
        title: Option<String>,
        worktree_path: Option<String>,
        now: &str,
    ) -> SideBranchRecord {
        let record = SideBranchRecord {
            branch_id,
            anchor_entry_id,
            agent_profile_id,
            status: SideBranchStatus::Active,
            mainline_epoch: self.mainline_epoch,
            title,
            worktree_path,
            summary_entry_id: None,
            detached_at_epoch: None,
            created_at: now.to_string(),
            updated_at: Some(now.to_string()),
        };
        self.side_branches.push(record.clone());
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();
        record
    }

    /// Appends or streams an assistant message text chunk scoped to `branch_id`.
    pub fn apply_branch_message_chunk(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        delta: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        if delta.is_empty() {
            return Vec::new();
        }
        self.header.updated_at = Some(now.to_string());
        if let Some(TranscriptEntry::AssistantMessage {
            id,
            text,
            is_streaming,
            ..
        }) = self.entries.iter_mut().rev().find(|e| {
            matches!(
                e,
                TranscriptEntry::AssistantMessage {
                    branch_id: Some(bid),
                    is_streaming: true,
                    detached: false,
                    ..
                } if bid == branch_id
            )
        }) {
            text.push_str(delta);
            let entry_id = id.clone();
            return vec![TranscriptDeltaOp::TextAppend {
                entry_id,
                field: "text".to_string(),
                delta: delta.to_string(),
                is_streaming: Some(*is_streaming),
            }];
        }

        let entry_id = self.next_entry_id("br_msg");
        let entry = TranscriptEntry::AssistantMessage {
            id: entry_id,
            timestamp: now.to_string(),
            text: delta.to_string(),
            is_streaming: true,
            message_id: None,
            agent_id: Some(agent_id.to_string()),
            model_id: None,
            model_label: None,
            turn_usage: None,
            turn_duration_ms: None,
            branch_id: Some(branch_id.to_string()),
            detached: false,
            detached_at_epoch: None,
            summary_of_branch_id: None,
        };
        self.entries.push(entry.clone());
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    /// Appends or streams a thought chunk scoped to `branch_id`.
    pub fn apply_branch_thought_chunk(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        delta: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        if delta.is_empty() {
            return Vec::new();
        }
        self.header.updated_at = Some(now.to_string());
        if let Some(TranscriptEntry::Thought { id, text, .. }) =
            self.entries.iter_mut().rev().find(|e| {
                matches!(
                    e,
                    TranscriptEntry::Thought {
                        branch_id: Some(bid),
                        completed_at: None,
                        detached: false,
                        ..
                    } if bid == branch_id
                )
            })
        {
            text.push_str(delta);
            return vec![TranscriptDeltaOp::TextAppend {
                entry_id: id.clone(),
                field: "text".to_string(),
                delta: delta.to_string(),
                is_streaming: Some(true),
            }];
        }

        let entry_id = self.next_entry_id("br_thought");
        let entry = TranscriptEntry::Thought {
            id: entry_id,
            timestamp: now.to_string(),
            text: delta.to_string(),
            started_at: now.to_string(),
            completed_at: None,
            agent_id: Some(agent_id.to_string()),
            model_id: None,
            model_label: None,
            branch_id: Some(branch_id.to_string()),
            detached: false,
            detached_at_epoch: None,
        };
        self.entries.push(entry.clone());
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    /// Finalizes any open streaming assistant/thought entries belonging to `branch_id`.
    pub fn finalize_branch_streaming(
        &mut self,
        branch_id: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        let mut ops = Vec::new();
        for entry in &mut self.entries {
            match entry {
                TranscriptEntry::AssistantMessage {
                    id,
                    is_streaming,
                    branch_id: Some(bid),
                    ..
                } if bid == branch_id && *is_streaming => {
                    *is_streaming = false;
                    ops.push(TranscriptDeltaOp::EntryFinalize {
                        entry_id: id.clone(),
                        completed_at: Some(now.to_string()),
                        is_streaming: false,
                        exit_code: None,
                        duration_ms: None,
                        turn_usage: None,
                        turn_duration_ms: None,
                    });
                }
                TranscriptEntry::Thought {
                    id,
                    completed_at,
                    branch_id: Some(bid),
                    ..
                } if bid == branch_id && completed_at.is_none() => {
                    *completed_at = Some(now.to_string());
                    ops.push(TranscriptDeltaOp::EntryFinalize {
                        entry_id: id.clone(),
                        completed_at: Some(now.to_string()),
                        is_streaming: false,
                        exit_code: None,
                        duration_ms: None,
                        turn_usage: None,
                        turn_duration_ms: None,
                    });
                }
                _ => {}
            }
        }
        ops
    }

    /// Lands a side branch back onto canonical `main` (ADR 0007 M2).
    ///
    /// - When `summary_text` is explicitly supplied, lands that concise return message with a
    ///   `summary_of_branch_id` link back to the full branch transcript.
    /// - Otherwise, inspects the branch's assistant replies and turn count: single-turn replies
    ///   within `direct_insert_max_chars` insert directly onto `main` (`direct_inserted = true`);
    ///   longer or multi-turn branches insert a concise excerpt linked to the full branch index.
    pub fn land_side_branch(
        &mut self,
        branch_id: &str,
        summary_text: Option<String>,
        direct_insert_max_chars: Option<usize>,
        now: &str,
    ) -> Option<BranchLandOutcome> {
        let branch_idx = self
            .side_branches
            .iter()
            .position(|b| b.branch_id == branch_id && b.status != SideBranchStatus::Detached)?;
        let agent_profile_id = self.side_branches[branch_idx].agent_profile_id.clone();

        let branch_messages: Vec<&str> = self
            .entries
            .iter()
            .filter_map(|e| match e {
                TranscriptEntry::AssistantMessage {
                    text,
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if bid == branch_id => Some(text.as_str()),
                _ => None,
            })
            .collect();

        let threshold = resolve_direct_insert_max_chars(direct_insert_max_chars);
        let (landed_text, direct_inserted) = if let Some(explicit) = summary_text
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        {
            (explicit, false)
        } else {
            let latest = branch_messages.last().copied().unwrap_or("").trim();
            let char_count = latest.chars().count();
            if branch_messages.len() <= 1 && char_count <= threshold {
                (latest.to_string(), true)
            } else {
                let excerpt: String = latest.chars().take(threshold).collect();
                (format!("{excerpt}…"), false)
            }
        };

        let summary_entry_id = self.next_entry_id("land");
        let summary_entry = TranscriptEntry::AssistantMessage {
            id: summary_entry_id.clone(),
            timestamp: now.to_string(),
            text: landed_text,
            is_streaming: false,
            message_id: None,
            agent_id: Some(agent_profile_id.clone()),
            model_id: None,
            model_label: None,
            turn_usage: None,
            turn_duration_ms: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
            summary_of_branch_id: Some(branch_id.to_string()),
        };

        self.entries.push(summary_entry.clone());
        if let Some(branch) = self.side_branches.get_mut(branch_idx) {
            branch.status = SideBranchStatus::Landed;
            branch.summary_entry_id = Some(summary_entry_id.clone());
            branch.updated_at = Some(now.to_string());
        }
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();

        let ops = vec![
            TranscriptDeltaOp::EntryAppend {
                entry: summary_entry.clone(),
            },
            TranscriptDeltaOp::SideBranchesReplace {
                side_branches: self.side_branches.clone(),
            },
        ];

        Some(BranchLandOutcome {
            summary_entry,
            summary_entry_id,
            direct_inserted,
            agent_profile_id,
            ops,
        })
    }

    /// Soft-prunes a side branch by detaching the branch record and cascading `detached = true`
    /// onto its entries (ADR 0007 M2).
    pub fn prune_side_branch(&mut self, branch_id: &str, now: &str) -> Option<BranchPruneOutcome> {
        let branch_idx = self
            .side_branches
            .iter()
            .position(|b| b.branch_id == branch_id)?;
        let agent_profile_id = self.side_branches[branch_idx].agent_profile_id.clone();
        let epoch = self.mainline_epoch;

        self.side_branches[branch_idx].status = SideBranchStatus::Detached;
        self.side_branches[branch_idx].detached_at_epoch = Some(epoch);
        self.side_branches[branch_idx].updated_at = Some(now.to_string());

        let mut detached_entry_ids = Vec::new();
        let mut ops = Vec::new();
        for entry in &mut self.entries {
            if !entry_is_detached(entry) && entry_branch_id(entry) == Some(branch_id) {
                let eid = entry_id_of(entry).to_string();
                set_entry_detached(entry, true, Some(epoch));
                detached_entry_ids.push(eid.clone());
                ops.push(TranscriptDeltaOp::EntryUpdate {
                    entry_id: eid,
                    entry: entry.clone(),
                });
            }
        }
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();
        ops.push(TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        });

        Some(BranchPruneOutcome {
            agent_profile_id,
            detached_entry_ids,
            ops,
        })
    }

    /// Pull-on-demand mainline delta & sibling summary index query (`session.branch.peek`).
    pub fn peek_branch(
        &self,
        branch_id: Option<&str>,
        since_entry_id: Option<&str>,
        include_sibling_summaries: bool,
    ) -> BranchPeekData {
        let effective_since = since_entry_id.or_else(|| {
            branch_id.and_then(|bid| {
                self.side_branches
                    .iter()
                    .find(|b| b.branch_id == bid)
                    .map(|b| b.anchor_entry_id.as_str())
            })
        });

        let active_mainline: Vec<&TranscriptEntry> = self
            .entries
            .iter()
            .filter(|e| !entry_is_detached(e) && entry_branch_id(e).is_none())
            .collect();

        let mainline_delta: Vec<TranscriptEntry> = match effective_since {
            Some(since_id) => {
                if let Some(pos) = active_mainline
                    .iter()
                    .position(|e| entry_id_of(e) == since_id)
                {
                    active_mainline[pos + 1..]
                        .iter()
                        .map(|e| (*e).clone())
                        .collect()
                } else {
                    active_mainline.iter().map(|e| (*e).clone()).collect()
                }
            }
            None => active_mainline.iter().map(|e| (*e).clone()).collect(),
        };

        let sibling_summaries = if include_sibling_summaries {
            self.side_branches
                .iter()
                .filter(|b| {
                    b.status != SideBranchStatus::Detached
                        && branch_id.map_or(true, |cur| b.branch_id != cur)
                })
                .map(|b| {
                    let preview = b
                        .summary_entry_id
                        .as_deref()
                        .and_then(|sid| self.entries.iter().find(|e| entry_id_of(e) == sid))
                        .map(|e| {
                            let raw = entry_searchable_text(e);
                            let trimmed = raw.trim();
                            if trimmed.chars().count() > 200 {
                                format!("{}…", trimmed.chars().take(200).collect::<String>())
                            } else {
                                trimmed.to_string()
                            }
                        });
                    SideBranchSummaryIndex {
                        branch_id: b.branch_id.clone(),
                        agent_profile_id: b.agent_profile_id.clone(),
                        status: b.status,
                        anchor_entry_id: b.anchor_entry_id.clone(),
                        summary_entry_id: b.summary_entry_id.clone(),
                        summary_preview: preview,
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        BranchPeekData {
            mainline_epoch: self.mainline_epoch,
            mainline_delta,
            sibling_summaries,
        }
    }
}
