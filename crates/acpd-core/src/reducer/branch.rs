//! Linear mainline reset, undo, and side-branch state transitions (ADR 0007).

use std::collections::{BTreeMap, HashSet};

use serde_json::Value;
use uuid::Uuid;

use crate::acp::{TokenUsage, ToolCallContent, ToolCallLocation, ToolCallStatus};
use crate::hub::{
    BranchHandleStatus, BranchLandedBy, BranchReturnPolicy, BranchTurnStatus,
    PromptAttachmentSummary, SideBranchRecord, SideBranchStatus, SideBranchSummaryIndex,
    TranscriptDeltaOp, TranscriptEntry,
};

use super::acp_updates::apply_terminal_meta_to_content;
use super::{
    derive_prompt_fallback_title, entry_branch_id, entry_id_of, entry_is_detached,
    entry_searchable_text, is_placeholder_title, set_entry_detached, SessionState,
};

/// Default character threshold below which a single-turn side-branch reply
/// inserts directly onto `main` without secondary summarization (ADR 0007 §3.2).
pub const DEFAULT_BRANCH_INLINE_MAX_CHARS: usize = 2_000;

/// Legacy constant alias preserved for backward compatibility.
pub const DEFAULT_BRANCH_DIRECT_INSERT_MAX_CHARS: usize = DEFAULT_BRANCH_INLINE_MAX_CHARS;

/// Resolves the inline direct-insert character threshold from explicit override,
/// `POLYGLOT_BRANCH_INLINE_MAX_CHARS` (ADR 0007 §3.2), or compatibility fallback
/// `POLYGLOT_BRANCH_DIRECT_INSERT_MAX_CHARS`.
pub fn resolve_direct_insert_max_chars(override_chars: Option<usize>) -> usize {
    if let Some(v) = override_chars {
        return v.max(1);
    }
    for key in [
        "POLYGLOT_BRANCH_INLINE_MAX_CHARS",
        "POLYGLOT_BRANCH_DIRECT_INSERT_MAX_CHARS",
    ] {
        if let Some(val) = std::env::var(key)
            .ok()
            .and_then(|s| s.trim().parse::<usize>().ok())
            .filter(|&v| v > 0)
        {
            return val;
        }
    }
    DEFAULT_BRANCH_INLINE_MAX_CHARS
}

/// Failure modes when landing a side branch onto `main`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchLandError {
    /// Target branch does not exist or is already `detached`.
    NotFound(String),
    /// Branch has no non-empty assistant output and no explicit `summary_text`.
    EmptyBranch(String),
}

/// Failure modes when resetting canonical `main` back to an anchor entry (ADR 0007 v2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MainlineResetError {
    /// Anchor entry does not exist on active canonical mainline.
    AnchorNotFound(String),
    /// `include_anchor == true` targeted the very first active mainline entry, which would empty the session.
    CannotResetFirstTurn(String),
}

/// Pre-reset landed state of a surviving branch whose mainline summary entry was detached (`#14`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnlandedBranchSnapshot {
    pub branch_id: String,
    pub previous_status: SideBranchStatus,
    pub summary_entry_id: Option<String>,
    pub landed_by: Option<BranchLandedBy>,
    pub merge_group_id: Option<String>,
    pub has_unlanded_updates: bool,
}

/// Saved pre-reset snapshot allowing lossless `session.mainline.undo_reset` (ADR 0007).
#[derive(Debug, Clone, PartialEq)]
pub struct MainlineResetUndoSnapshot {
    pub previous_epoch: u64,
    pub reset_epoch: u64,
    pub detached_entry_ids: Vec<String>,
    pub detached_branch_previous_statuses: Vec<(String, SideBranchStatus)>,
    pub unlanded_branches: Vec<UnlandedBranchSnapshot>,
}

/// Summary returned by [`SessionState::try_reset_mainline`] / [`SessionState::reset_mainline`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MainlineResetOutcome {
    pub previous_epoch: u64,
    pub mainline_epoch: u64,
    pub detached_entry_ids: Vec<String>,
    pub detached_branch_ids: Vec<String>,
    pub unlanded_branch_ids: Vec<String>,
    pub invalidated_handle_keys: Vec<String>,
    pub no_op: bool,
}

/// Summary returned by [`SessionState::undo_mainline_reset`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MainlineUndoOutcome {
    pub restored_epoch: u64,
    pub mainline_epoch: u64,
    pub restored_entry_ids: Vec<String>,
    pub restored_branch_ids: Vec<String>,
}

/// Summarization eligibility stats for a side branch (`#12`, ADR 0007 §3.4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchSummarizationStats {
    pub assistant_turns: usize,
    pub latest_reply_chars: usize,
    pub inline_max_chars: usize,
    pub needs_summarization: bool,
}

/// Summary returned by [`SessionState::try_land_side_branch`] / [`SessionState::land_side_branch`].
#[derive(Debug, Clone, PartialEq)]
pub struct BranchLandOutcome {
    pub summary_entry: TranscriptEntry,
    pub summary_entry_id: String,
    pub direct_inserted: bool,
    pub replaced_existing: bool,
    /// `true` when existing canonical mainline entries were mutated or detached (e.g. re-land or
    /// `switch_adopted`), indicating `mainline_epoch` incremented and hot mainline handles must reset.
    pub mutated_existing_mainline: bool,
    pub mainline_epoch: u64,
    pub merge_group_id: Option<String>,
    pub agent_profile_id: String,
    pub ops: Vec<TranscriptDeltaOp>,
}

/// Per-branch outcome inside [`BranchLandBatchOutcome`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchLandBatchItemOutcome {
    pub branch_id: String,
    pub summary_entry_id: String,
    pub direct_inserted: bool,
    pub replaced_existing: bool,
    pub agent_profile_id: String,
}

/// Summary returned by [`SessionState::try_land_side_branches_batch`].
#[derive(Debug, Clone, PartialEq)]
pub struct BranchLandBatchOutcome {
    pub items: Vec<BranchLandBatchItemOutcome>,
    pub mutated_existing_mainline: bool,
    pub mainline_epoch: u64,
    pub merge_group_id: Option<String>,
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
    pub peer_entries: Vec<TranscriptEntry>,
}

fn mint_merge_group_id() -> String {
    format!("mg_{}", &Uuid::new_v4().simple().to_string()[..12])
}

fn normalize_merge_group_id(raw: Option<String>) -> Option<String> {
    raw.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn set_entry_merge_group_id(entry: &mut TranscriptEntry, mg: Option<String>) -> bool {
    if let TranscriptEntry::AssistantMessage { merge_group_id, .. } = entry {
        if *merge_group_id != mg {
            *merge_group_id = mg;
            return true;
        }
    }
    false
}

/// Clean boundary-aware truncation for oversized landed branch excerpts.
fn truncate_clean_boundary(text: &str, max_chars: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= max_chars {
        return text.to_string();
    }
    let slice = &chars[..max_chars];
    let min_keep = (max_chars * 3) / 4;

    // Prefer paragraph, newline, sentence, or whitespace boundaries in the trailing quarter.
    let cut = slice
        .iter()
        .enumerate()
        .skip(min_keep)
        .rev()
        .find(|(_, c)| matches!(c, '\n' | '.' | '!' | '?' | '。' | '！' | '？'))
        .map(|(idx, c)| if *c == '\n' { idx } else { idx + 1 })
        .or_else(|| {
            slice
                .iter()
                .enumerate()
                .skip(min_keep)
                .rev()
                .find(|(_, c)| c.is_whitespace())
                .map(|(idx, _)| idx)
        })
        .unwrap_or(max_chars);

    let candidate: String = chars[..cut].iter().collect();
    let trimmed = candidate.trim_end();
    format!("{trimmed}…")
}

impl SessionState {
    /// Appends a mainline `UserPrompt` anchor for a side-branch broadcast without
    /// locking the main session into `SessionStatus::Running` (side branches stream
    /// independently and never block `main`).
    pub fn append_broadcast_anchor_prompt(
        &mut self,
        text: impl Into<String>,
        now: &str,
    ) -> (String, Vec<TranscriptDeltaOp>) {
        self.append_broadcast_anchor_prompt_rich(text, Vec::new(), now)
    }

    /// Appends a mainline `UserPrompt` anchor with optional attachment summaries.
    pub fn append_broadcast_anchor_prompt_rich(
        &mut self,
        text: impl Into<String>,
        attachments: Vec<PromptAttachmentSummary>,
        now: &str,
    ) -> (String, Vec<TranscriptDeltaOp>) {
        let mut ops = self.finalize_streaming_tail(now);
        let prompt_text: String = text.into();
        let id = self.next_entry_id("user");
        let entry = TranscriptEntry::UserPrompt {
            id: id.clone(),
            timestamp: now.to_string(),
            text: prompt_text.clone(),
            attachments,
            invoked_skill_label: None,
            compat_notice: None,
            is_steered: false,
            source_session_id: None,
            source_session_title: None,
            delegation_depth: None,
            sender_device_name: None,
            branch_id: None,
            detached: false,
            detached_at_epoch: None,
        };
        self.entries.push(entry.clone());
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();

        ops.push(TranscriptDeltaOp::EntryAppend { entry });
        if self.header.custom_title.is_none() && is_placeholder_title(&self.header.title) {
            if let Some(fallback) = derive_prompt_fallback_title(&prompt_text) {
                self.header.title = fallback.clone();
                ops.push(TranscriptDeltaOp::TitleUpdate { title: fallback });
            }
        }
        (id, ops)
    }

    /// Refreshes header counters (`entry_count`, `mainline_epoch`, `active_branch_count`)
    /// from the active non-detached mainline entries and side branches.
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

    /// Counts how many active mainline turns occurred strictly after `anchor_entry_id`.
    pub fn mainline_turns_since_anchor(&self, anchor_entry_id: &str) -> usize {
        let active_main: Vec<&TranscriptEntry> = self
            .entries
            .iter()
            .filter(|e| !entry_is_detached(e) && entry_branch_id(e).is_none())
            .collect();
        let Some(pos) = active_main
            .iter()
            .position(|e| entry_id_of(e) == anchor_entry_id)
        else {
            return 0;
        };
        let tail = &active_main[pos + 1..];
        let user_turns = tail
            .iter()
            .filter(|e| matches!(e, TranscriptEntry::UserPrompt { .. }))
            .count();
        if user_turns > 0 {
            user_turns
        } else {
            tail.iter()
                .filter(|e| matches!(e, TranscriptEntry::AssistantMessage { .. }))
                .count()
        }
    }

    /// Resets the canonical mainline back to `anchor_entry_id` (`include_anchor = false` keeps the
    /// anchor and detaches strictly after it; `include_anchor = true` detaches `[anchor_pos..]`
    /// inclusively while rejecting resetting the very first active mainline entry so a session can
    /// never become empty).
    ///
    /// Also reverts any surviving non-detached side branch whose `summary_entry_id` was detached
    /// back to `SideBranchStatus::Active` (storing its prior landed metadata in `last_reset_undo`
    /// for lossless undo), and returns a clean `no_op: true` without mutating epoch/handles/undo
    /// when nothing would be detached or unlanded (ADR 0007 v2 `#14`, `#15`, `#16`).
    pub fn try_reset_mainline(
        &mut self,
        anchor_entry_id: &str,
        include_anchor: bool,
        now: &str,
    ) -> Result<MainlineResetOutcome, MainlineResetError> {
        let anchor_pos = self
            .entries
            .iter()
            .position(|e| {
                entry_id_of(e) == anchor_entry_id
                    && !entry_is_detached(e)
                    && entry_branch_id(e).is_none()
            })
            .ok_or_else(|| MainlineResetError::AnchorNotFound(anchor_entry_id.to_string()))?;

        if include_anchor {
            let has_prior_active_mainline = self.entries[..anchor_pos]
                .iter()
                .any(|e| !entry_is_detached(e) && entry_branch_id(e).is_none());
            if !has_prior_active_mainline {
                return Err(MainlineResetError::CannotResetFirstTurn(
                    anchor_entry_id.to_string(),
                ));
            }
        }

        let detach_start = if include_anchor {
            anchor_pos
        } else {
            anchor_pos + 1
        };

        // Pre-scan to detect no-op resets cleanly without mutating epoch, handles, or undo snapshot (`#15`).
        let planned_mainline_ids: HashSet<String> = self.entries[detach_start..]
            .iter()
            .filter(|e| !entry_is_detached(e) && entry_branch_id(e).is_none())
            .map(|e| entry_id_of(e).to_string())
            .collect();
        let planned_detached_branches: HashSet<String> = self
            .side_branches
            .iter()
            .filter(|b| {
                b.status != SideBranchStatus::Detached
                    && planned_mainline_ids.contains(&b.anchor_entry_id)
            })
            .map(|b| b.branch_id.clone())
            .collect();
        let has_planned_unlanded = self.side_branches.iter().any(|b| {
            b.status != SideBranchStatus::Detached
                && !planned_detached_branches.contains(&b.branch_id)
                && b.summary_entry_id
                    .as_deref()
                    .is_some_and(|sid| planned_mainline_ids.contains(sid))
        });

        if planned_mainline_ids.is_empty()
            && planned_detached_branches.is_empty()
            && !has_planned_unlanded
        {
            return Ok(MainlineResetOutcome {
                previous_epoch: self.mainline_epoch,
                mainline_epoch: self.mainline_epoch,
                detached_entry_ids: Vec::new(),
                detached_branch_ids: Vec::new(),
                unlanded_branch_ids: Vec::new(),
                invalidated_handle_keys: Vec::new(),
                no_op: true,
            });
        }

        let previous_epoch = self.mainline_epoch;
        let new_epoch = previous_epoch.saturating_add(1);
        let mut detached_entry_ids = Vec::new();
        let mut detached_entry_set = HashSet::new();

        for entry in self.entries.iter_mut().skip(detach_start) {
            if !entry_is_detached(entry) && entry_branch_id(entry).is_none() {
                let eid = entry_id_of(entry).to_string();
                set_entry_detached(entry, true, Some(new_epoch));
                detached_entry_set.insert(eid.clone());
                detached_entry_ids.push(eid);
            }
        }

        let mut detached_branch_ids = Vec::new();
        let mut detached_branch_prev = Vec::new();
        let mut detached_branch_set = HashSet::new();
        let mut unlanded_branch_ids = Vec::new();
        let mut unlanded_branches = Vec::new();

        for branch in &mut self.side_branches {
            if branch.status == SideBranchStatus::Detached {
                continue;
            }
            if detached_entry_set.contains(&branch.anchor_entry_id) {
                detached_branch_prev.push((branch.branch_id.clone(), branch.status));
                branch.status = SideBranchStatus::Detached;
                branch.detached_at_epoch = Some(new_epoch);
                branch.turn_status = Some(BranchTurnStatus::Idle);
                branch.updated_at = Some(now.to_string());
                detached_branch_set.insert(branch.branch_id.clone());
                detached_branch_ids.push(branch.branch_id.clone());
            } else if branch
                .summary_entry_id
                .as_deref()
                .is_some_and(|sid| detached_entry_set.contains(sid))
            {
                // Surviving branch whose mainline summary entry was detached (`#14`): revert to Active
                // and clear dangling landed pointers, saving prior state for lossless undo.
                unlanded_branches.push(UnlandedBranchSnapshot {
                    branch_id: branch.branch_id.clone(),
                    previous_status: branch.status,
                    summary_entry_id: branch.summary_entry_id.clone(),
                    landed_by: branch.landed_by,
                    merge_group_id: branch.merge_group_id.clone(),
                    has_unlanded_updates: branch.has_unlanded_updates,
                });
                branch.status = SideBranchStatus::Active;
                branch.summary_entry_id = None;
                branch.landed_by = None;
                branch.merge_group_id = None;
                branch.has_unlanded_updates = false;
                branch.updated_at = Some(now.to_string());
                unlanded_branch_ids.push(branch.branch_id.clone());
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
            unlanded_branches,
        });
        self.refresh_branch_header_fields();

        Ok(MainlineResetOutcome {
            previous_epoch,
            mainline_epoch: new_epoch,
            detached_entry_ids,
            detached_branch_ids,
            unlanded_branch_ids,
            invalidated_handle_keys,
            no_op: false,
        })
    }

    /// Backward-compatible wrapper around [`Self::try_reset_mainline`] with `include_anchor = false`.
    pub fn reset_mainline(
        &mut self,
        anchor_entry_id: &str,
        now: &str,
    ) -> Option<MainlineResetOutcome> {
        self.try_reset_mainline(anchor_entry_id, false, now).ok()
    }

    /// Reverses the most recent `reset_mainline` operation using retained `detached` tombstones
    /// and unlanded branch snapshots.
    pub fn undo_mainline_reset(&mut self, now: &str) -> Option<MainlineUndoOutcome> {
        let undo = self.last_reset_undo.take()?;
        let entry_set: HashSet<&str> = undo.detached_entry_ids.iter().map(String::as_str).collect();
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
        for snap in undo.unlanded_branches {
            if let Some(branch) = self
                .side_branches
                .iter_mut()
                .find(|b| b.branch_id == snap.branch_id)
            {
                branch.status = snap.previous_status;
                branch.summary_entry_id = snap.summary_entry_id;
                branch.landed_by = snap.landed_by;
                branch.merge_group_id = snap.merge_group_id;
                branch.has_unlanded_updates = snap.has_unlanded_updates;
                branch.updated_at = Some(now.to_string());
                if !restored_branch_ids.contains(&snap.branch_id) {
                    restored_branch_ids.push(snap.branch_id);
                }
            }
        }
        // Advance epoch forward rather than reusing a previously invalidated epoch so stale
        // upstream provider handles never silently resume with diverged server state.
        let new_epoch = self.mainline_epoch.saturating_add(1);
        for handle in &mut self.branch_handles {
            if handle.status == BranchHandleStatus::Active && handle.mainline_epoch < new_epoch {
                handle.status = BranchHandleStatus::Invalidated;
            }
        }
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
        self.create_side_branch_with_policy(
            branch_id,
            anchor_entry_id,
            agent_profile_id,
            title,
            worktree_path,
            None,
            now,
        )
    }

    /// Registers a new attached side branch with an explicit [`BranchReturnPolicy`].
    #[allow(clippy::too_many_arguments)]
    pub fn create_side_branch_with_policy(
        &mut self,
        branch_id: String,
        anchor_entry_id: String,
        agent_profile_id: String,
        title: Option<String>,
        worktree_path: Option<String>,
        return_policy: Option<BranchReturnPolicy>,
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
            merge_group_id: None,
            detached_at_epoch: None,
            pinned: false,
            tags: Vec::new(),
            return_policy,
            landed_by: None,
            turn_status: Some(BranchTurnStatus::Idle),
            suppressed_questions_count: 0,
            has_unlanded_updates: false,
            created_at: now.to_string(),
            updated_at: Some(now.to_string()),
        };
        self.side_branches.push(record.clone());
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();
        record
    }

    /// Updates live `turn_status` (`idle` | `running` | `error`) on a side branch.
    pub fn set_branch_turn_status(
        &mut self,
        branch_id: &str,
        turn_status: BranchTurnStatus,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        let Some(branch) = self
            .side_branches
            .iter_mut()
            .find(|b| b.branch_id == branch_id)
        else {
            return Vec::new();
        };
        if branch.turn_status == Some(turn_status) {
            return Vec::new();
        }
        branch.turn_status = Some(turn_status);
        branch.updated_at = Some(now.to_string());
        self.header.updated_at = Some(now.to_string());
        vec![TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        }]
    }

    /// Increments the silent suppressed-questions counter when a side branch attempts an
    /// interactive question/elicitation (`ask_question`) that cannot hijack mainline (ADR 0007 §2.3).
    pub fn increment_branch_suppressed_questions(
        &mut self,
        branch_id: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        let Some(branch) = self
            .side_branches
            .iter_mut()
            .find(|b| b.branch_id == branch_id)
        else {
            return Vec::new();
        };
        branch.suppressed_questions_count = branch.suppressed_questions_count.saturating_add(1);
        branch.updated_at = Some(now.to_string());
        self.header.updated_at = Some(now.to_string());
        vec![TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        }]
    }

    /// Appends a follow-up user prompt inside an existing side branch (ADR 0007 M3).
    /// Reactivates a previously landed branch so it can be refined and re-landed.
    pub fn apply_branch_user_prompt(
        &mut self,
        branch_id: &str,
        text: String,
        now: &str,
    ) -> Option<(SideBranchRecord, Vec<TranscriptDeltaOp>)> {
        let idx = self
            .side_branches
            .iter()
            .position(|b| b.branch_id == branch_id && b.status != SideBranchStatus::Detached)?;
        let entry_id = self.next_entry_id("br_user");
        let entry = TranscriptEntry::UserPrompt {
            id: entry_id,
            timestamp: now.to_string(),
            text,
            attachments: Vec::new(),
            invoked_skill_label: None,
            compat_notice: None,
            is_steered: false,
            source_session_id: None,
            source_session_title: None,
            delegation_depth: None,
            sender_device_name: None,
            branch_id: Some(branch_id.to_string()),
            detached: false,
            detached_at_epoch: None,
        };
        self.entries.push(entry.clone());
        let mut ops = vec![TranscriptDeltaOp::EntryAppend { entry }];
        let mut metadata_changed = false;
        if self.side_branches[idx].status == SideBranchStatus::Landed {
            self.side_branches[idx].status = SideBranchStatus::Active;
            metadata_changed = true;
        }
        if self.side_branches[idx].summary_entry_id.is_some()
            && !self.side_branches[idx].has_unlanded_updates
        {
            self.side_branches[idx].has_unlanded_updates = true;
            metadata_changed = true;
        }
        if metadata_changed {
            self.side_branches[idx].updated_at = Some(now.to_string());
            self.refresh_branch_header_fields();
            ops.push(TranscriptDeltaOp::SideBranchesReplace {
                side_branches: self.side_branches.clone(),
            });
        }
        self.header.updated_at = Some(now.to_string());
        Some((self.side_branches[idx].clone(), ops))
    }

    /// Updates mutable Turn Graph curation metadata (title, pinned, tags) on a side branch (ADR 0007 M3).
    pub fn update_side_branch(
        &mut self,
        branch_id: &str,
        title: Option<String>,
        pinned: Option<bool>,
        tags: Option<Vec<String>>,
        now: &str,
    ) -> Option<Vec<TranscriptDeltaOp>> {
        let branch = self
            .side_branches
            .iter_mut()
            .find(|b| b.branch_id == branch_id)?;
        if let Some(t) = title {
            let trimmed = t.trim().to_string();
            branch.title = if trimmed.is_empty() {
                None
            } else {
                Some(trimmed)
            };
        }
        if let Some(p) = pinned {
            branch.pinned = p;
        }
        if let Some(raw_tags) = tags {
            let mut clean: Vec<String> = Vec::new();
            for tag in raw_tags {
                let t = tag.trim().to_string();
                if !t.is_empty() && !clean.contains(&t) {
                    clean.push(t);
                }
            }
            branch.tags = clean;
        }
        branch.updated_at = Some(now.to_string());
        self.header.updated_at = Some(now.to_string());
        Some(vec![TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        }])
    }

    /// Restores a previously pruned (`detached`) side branch and its entries (Undo prune, ADR 0007 M3).
    pub fn restore_side_branch(
        &mut self,
        branch_id: &str,
        now: &str,
    ) -> Option<Vec<TranscriptDeltaOp>> {
        let idx = self
            .side_branches
            .iter()
            .position(|b| b.branch_id == branch_id && b.status == SideBranchStatus::Detached)?;
        self.side_branches[idx].status = SideBranchStatus::Active;
        self.side_branches[idx].detached_at_epoch = None;
        self.side_branches[idx].turn_status = Some(BranchTurnStatus::Idle);
        self.side_branches[idx].updated_at = Some(now.to_string());

        let mut ops = Vec::new();
        for entry in &mut self.entries {
            if entry_is_detached(entry) && entry_branch_id(entry) == Some(branch_id) {
                set_entry_detached(entry, false, None);
                ops.push(TranscriptDeltaOp::EntryUpdate {
                    entry_id: entry_id_of(entry).to_string(),
                    entry: entry.clone(),
                });
            }
        }
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();
        ops.push(TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        });
        Some(ops)
    }

    /// Appends or streams an assistant message text chunk scoped to `branch_id`.
    pub fn apply_branch_message_chunk(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        delta: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.apply_branch_message_chunk_with_model(branch_id, agent_id, None, None, delta, now)
    }

    /// Appends or streams an assistant message text chunk scoped to `branch_id` with optional model attribution.
    pub fn apply_branch_message_chunk_with_model(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        model_id: Option<String>,
        model_label: Option<String>,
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
            model_id,
            model_label,
            turn_usage: None,
            turn_duration_ms: None,
            branch_id: Some(branch_id.to_string()),
            detached: false,
            detached_at_epoch: None,
            summary_of_branch_id: None,
            landed_by: None,
            merge_group_id: None,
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
        self.apply_branch_thought_chunk_with_model(branch_id, agent_id, None, None, delta, now)
    }

    /// Appends or streams a thought chunk scoped to `branch_id` with optional model attribution.
    pub fn apply_branch_thought_chunk_with_model(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        model_id: Option<String>,
        model_label: Option<String>,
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
            model_id,
            model_label,
            branch_id: Some(branch_id.to_string()),
            detached: false,
            detached_at_epoch: None,
        };
        self.entries.push(entry.clone());
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    /// Appends or updates a `ToolCall` entry strictly scoped to `branch_id` without
    /// touching canonical mainline `header.entry_count`, `activity_state`, or `plan`.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_branch_tool_call(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        tool_call_id: &str,
        title: &str,
        kind: &Option<String>,
        status: ToolCallStatus,
        locations: &[ToolCallLocation],
        content: &[ToolCallContent],
        raw_input: &Option<Value>,
        raw_output: &Option<Value>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.header.updated_at = Some(now.to_string());
        if let Some(TranscriptEntry::ToolCall {
            id,
            title: cur_title,
            kind: cur_kind,
            status: cur_status,
            locations: cur_locs,
            content: cur_content,
            raw_input: cur_in,
            raw_output: cur_out,
            ..
        }) = self.find_branch_tool_call_mut(branch_id, tool_call_id)
        {
            *cur_title = title.to_string();
            if kind.is_some() {
                *cur_kind = kind.clone();
            }
            *cur_status = status;
            if !locations.is_empty() {
                *cur_locs = locations.to_vec();
            }
            if !content.is_empty() {
                *cur_content = content.to_vec();
            }
            if raw_input.is_some() {
                *cur_in = raw_input.clone();
            }
            if raw_output.is_some() {
                *cur_out = raw_output.clone();
            }
            let entry_id = id.clone();
            return vec![TranscriptDeltaOp::ToolCallPatch {
                entry_id,
                tool_call_id: tool_call_id.to_string(),
                title: Some(title.to_string()),
                kind: kind.clone(),
                status: Some(status),
                locations: (!locations.is_empty()).then(|| locations.to_vec()),
                content: (!content.is_empty()).then(|| content.to_vec()),
                raw_input: raw_input.clone(),
                raw_output: raw_output.clone(),
                terminal_output_delta: None,
                terminal_meta_id: None,
                terminal_exit_code: None,
            }];
        }

        let entry_id = self.next_entry_id("br_tool");
        let entry = TranscriptEntry::ToolCall {
            id: entry_id,
            timestamp: now.to_string(),
            tool_call_id: tool_call_id.to_string(),
            title: title.to_string(),
            kind: kind.clone(),
            status,
            locations: locations.to_vec(),
            content: content.to_vec(),
            raw_input: raw_input.clone(),
            raw_output: raw_output.clone(),
            agent_id: Some(agent_id.to_string()),
            branch_id: Some(branch_id.to_string()),
            detached: false,
            detached_at_epoch: None,
        };
        self.entries.push(entry.clone());
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    /// Patches or synthesizes a `ToolCallUpdate` strictly scoped to `branch_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_branch_tool_call_update(
        &mut self,
        branch_id: &str,
        agent_id: &str,
        tool_call_id: &str,
        title: &Option<String>,
        kind: &Option<String>,
        status: Option<ToolCallStatus>,
        locations: &Option<Vec<ToolCallLocation>>,
        content: &Option<Vec<ToolCallContent>>,
        raw_input: &Option<Value>,
        raw_output: &Option<Value>,
        terminal_meta_id: &Option<String>,
        terminal_output_delta: &Option<String>,
        terminal_exit_code: Option<i32>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.header.updated_at = Some(now.to_string());
        if let Some(TranscriptEntry::ToolCall {
            id,
            title: cur_title,
            kind: cur_kind,
            status: cur_status,
            locations: cur_locs,
            content: cur_content,
            raw_input: cur_in,
            raw_output: cur_out,
            ..
        }) = self.find_branch_tool_call_mut(branch_id, tool_call_id)
        {
            if let Some(t) = title {
                *cur_title = t.clone();
            }
            if let Some(k) = kind {
                *cur_kind = Some(k.clone());
            }
            if let Some(st) = status {
                *cur_status = st;
            }
            if let Some(locs) = locations {
                *cur_locs = locs.clone();
            }
            if let Some(cnt) = content {
                *cur_content = cnt.clone();
            }
            if let Some(ri) = raw_input {
                *cur_in = Some(ri.clone());
            }
            if let Some(ro) = raw_output {
                *cur_out = Some(ro.clone());
            }
            if terminal_output_delta.is_some() || terminal_exit_code.is_some() {
                apply_terminal_meta_to_content(
                    cur_content,
                    terminal_meta_id.as_deref().unwrap_or(tool_call_id),
                    terminal_output_delta.as_deref(),
                    terminal_exit_code,
                );
            }
            let entry_id = id.clone();
            return vec![TranscriptDeltaOp::ToolCallPatch {
                entry_id,
                tool_call_id: tool_call_id.to_string(),
                title: title.clone(),
                kind: kind.clone(),
                status,
                locations: locations.clone(),
                content: content.clone(),
                raw_input: raw_input.clone(),
                raw_output: raw_output.clone(),
                terminal_output_delta: terminal_output_delta.clone(),
                terminal_meta_id: terminal_meta_id.clone(),
                terminal_exit_code,
            }];
        }

        let mut initial_content = content.clone().unwrap_or_default();
        if terminal_output_delta.is_some() || terminal_exit_code.is_some() {
            apply_terminal_meta_to_content(
                &mut initial_content,
                terminal_meta_id.as_deref().unwrap_or(tool_call_id),
                terminal_output_delta.as_deref(),
                terminal_exit_code,
            );
        }
        let entry_id = self.next_entry_id("br_tool");
        let entry = TranscriptEntry::ToolCall {
            id: entry_id,
            timestamp: now.to_string(),
            tool_call_id: tool_call_id.to_string(),
            title: title.clone().unwrap_or_else(|| "Tool call".to_string()),
            kind: kind.clone(),
            status: status.unwrap_or(ToolCallStatus::InProgress),
            locations: locations.clone().unwrap_or_default(),
            content: initial_content,
            raw_input: raw_input.clone(),
            raw_output: raw_output.clone(),
            agent_id: Some(agent_id.to_string()),
            branch_id: Some(branch_id.to_string()),
            detached: false,
            detached_at_epoch: None,
        };
        self.entries.push(entry.clone());
        vec![TranscriptDeltaOp::EntryAppend { entry }]
    }

    fn find_branch_tool_call_mut(
        &mut self,
        branch_id: &str,
        tool_call_id: &str,
    ) -> Option<&mut TranscriptEntry> {
        self.entries.iter_mut().rev().find(|entry| {
            matches!(
                entry,
                TranscriptEntry::ToolCall {
                    tool_call_id: id,
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if id == tool_call_id && bid == branch_id
            )
        })
    }

    /// Stamps resolved turn telemetry (`turn_usage`, `turn_duration_ms`, `model_id`, `model_label`)
    /// onto the latest active `AssistantMessage` in `branch_id` and emits `EntryUpdate` matching
    /// mainline telemetry parity (`#13`).
    pub fn stamp_branch_turn_telemetry(
        &mut self,
        branch_id: &str,
        usage: Option<TokenUsage>,
        turn_duration_ms: Option<u64>,
        model_id: Option<String>,
        model_label: Option<String>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        if usage.is_none()
            && turn_duration_ms.is_none()
            && model_id.is_none()
            && model_label.is_none()
        {
            return Vec::new();
        }
        let Some(entry) = self.entries.iter_mut().rev().find(|e| {
            matches!(
                e,
                TranscriptEntry::AssistantMessage {
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if bid == branch_id
            )
        }) else {
            return Vec::new();
        };

        let mut changed = false;
        let entry_id = match entry {
            TranscriptEntry::AssistantMessage {
                id,
                turn_usage,
                turn_duration_ms: dur,
                model_id: cur_model_id,
                model_label: cur_model_label,
                ..
            } => {
                if let Some(u) = usage {
                    if turn_usage.as_ref() != Some(&u) {
                        *turn_usage = Some(u);
                        changed = true;
                    }
                }
                if let Some(d) = turn_duration_ms {
                    if *dur != Some(d) {
                        *dur = Some(d);
                        changed = true;
                    }
                }
                if let Some(mid) = model_id.filter(|s| !s.trim().is_empty()) {
                    if cur_model_id.as_deref() != Some(mid.as_str()) {
                        *cur_model_id = Some(mid);
                        changed = true;
                    }
                }
                if let Some(mlabel) = model_label.filter(|s| !s.trim().is_empty()) {
                    if cur_model_label.as_deref() != Some(mlabel.as_str()) {
                        *cur_model_label = Some(mlabel);
                        changed = true;
                    }
                }
                id.clone()
            }
            _ => return Vec::new(),
        };

        if !changed {
            return Vec::new();
        }
        let updated = entry.clone();
        self.header.updated_at = Some(now.to_string());
        vec![TranscriptDeltaOp::EntryUpdate {
            entry_id,
            entry: updated,
        }]
    }

    /// Computes multi-turn / oversized summarization eligibility stats for `branch_id` (`#12`).
    pub fn branch_summarization_stats(
        &self,
        branch_id: &str,
        direct_insert_max_chars: Option<usize>,
    ) -> Option<BranchSummarizationStats> {
        let inline_max_chars = resolve_direct_insert_max_chars(direct_insert_max_chars);
        let branch_messages: Vec<&str> = self
            .entries
            .iter()
            .filter_map(|e| match e {
                TranscriptEntry::AssistantMessage {
                    text,
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if bid == branch_id => {
                    let t = text.trim();
                    (!t.is_empty()).then_some(t)
                }
                _ => None,
            })
            .collect();
        let latest = branch_messages.last().copied()?;
        let assistant_turns = branch_messages.len();
        let latest_reply_chars = latest.chars().count();
        Some(BranchSummarizationStats {
            assistant_turns,
            latest_reply_chars,
            inline_max_chars,
            needs_summarization: assistant_turns > 1 || latest_reply_chars > inline_max_chars,
        })
    }

    fn latest_branch_assistant_metadata(
        &self,
        branch_id: &str,
    ) -> (
        Option<String>,
        Option<String>,
        Option<TokenUsage>,
        Option<u64>,
    ) {
        self.entries
            .iter()
            .rev()
            .find_map(|e| match e {
                TranscriptEntry::AssistantMessage {
                    branch_id: Some(bid),
                    detached: false,
                    model_id,
                    model_label,
                    turn_usage,
                    turn_duration_ms,
                    ..
                } if bid == branch_id => Some((
                    model_id.clone(),
                    model_label.clone(),
                    turn_usage.clone(),
                    *turn_duration_ms,
                )),
                _ => None,
            })
            .unwrap_or((None, None, None, None))
    }

    /// Stamps `turn_usage` / `turn_duration_ms` onto the latest active `AssistantMessage` in `branch_id`.
    pub fn apply_branch_turn_usage(
        &mut self,
        branch_id: &str,
        usage: Option<TokenUsage>,
        turn_duration_ms: Option<u64>,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        if usage.is_none() && turn_duration_ms.is_none() {
            return Vec::new();
        }
        if let Some(TranscriptEntry::AssistantMessage {
            id,
            turn_usage,
            turn_duration_ms: dur,
            is_streaming,
            ..
        }) = self.entries.iter_mut().rev().find(|e| {
            matches!(
                e,
                TranscriptEntry::AssistantMessage {
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if bid == branch_id
            )
        }) {
            if usage.is_some() {
                *turn_usage = usage.clone();
            }
            if turn_duration_ms.is_some() {
                *dur = turn_duration_ms;
            }
            return vec![TranscriptDeltaOp::EntryFinalize {
                entry_id: id.clone(),
                completed_at: Some(now.to_string()),
                is_streaming: *is_streaming,
                exit_code: None,
                duration_ms: None,
                turn_usage: usage,
                turn_duration_ms,
            }];
        }
        Vec::new()
    }

    /// Finalizes any open streaming assistant/thought/tool entries belonging to `branch_id`.
    pub fn finalize_branch_streaming(
        &mut self,
        branch_id: &str,
        now: &str,
    ) -> Vec<TranscriptDeltaOp> {
        self.finalize_branch_open_entries(branch_id, now, ToolCallStatus::Completed)
    }

    /// Finalizes open streaming assistant/thought entries and unresolved tool calls scoped to `branch_id`.
    pub fn finalize_branch_open_entries(
        &mut self,
        branch_id: &str,
        now: &str,
        tool_terminal_status: ToolCallStatus,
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
                TranscriptEntry::ToolCall {
                    id,
                    tool_call_id,
                    status,
                    branch_id: Some(bid),
                    ..
                } if bid == branch_id
                    && matches!(status, ToolCallStatus::Pending | ToolCallStatus::InProgress) =>
                {
                    *status = tool_terminal_status;
                    ops.push(TranscriptDeltaOp::ToolCallPatch {
                        entry_id: id.clone(),
                        tool_call_id: tool_call_id.clone(),
                        title: None,
                        kind: None,
                        status: Some(tool_terminal_status),
                        locations: None,
                        content: None,
                        raw_input: None,
                        raw_output: None,
                        terminal_output_delta: None,
                        terminal_meta_id: None,
                        terminal_exit_code: None,
                    });
                }
                _ => {}
            }
        }
        ops
    }

    fn resolve_landed_text(
        &self,
        branch_id: &str,
        summary_text: Option<String>,
        direct_insert_max_chars: Option<usize>,
    ) -> Result<(String, bool), BranchLandError> {
        let threshold = resolve_direct_insert_max_chars(direct_insert_max_chars);
        if let Some(explicit) = summary_text
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        {
            return Ok((explicit, false));
        }

        let branch_messages: Vec<&str> = self
            .entries
            .iter()
            .filter_map(|e| match e {
                TranscriptEntry::AssistantMessage {
                    text,
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if bid == branch_id => {
                    let t = text.trim();
                    (!t.is_empty()).then_some(t)
                }
                _ => None,
            })
            .collect();

        let Some(latest) = branch_messages.last().copied() else {
            return Err(BranchLandError::EmptyBranch(branch_id.to_string()));
        };

        let char_count = latest.chars().count();
        if branch_messages.len() <= 1 && char_count <= threshold {
            Ok((latest.to_string(), true))
        } else if char_count <= threshold {
            Ok((latest.to_string(), false))
        } else {
            Ok((truncate_clean_boundary(latest, threshold), false))
        }
    }

    /// Lands a side branch back onto canonical `main` (`session.branch.land`, ADR 0007 M2/M3/v2).
    ///
    /// Returns [`Err(BranchLandError::EmptyBranch)`] when the branch has no non-empty assistant
    /// output and no explicit `summary_text` was supplied.
    #[allow(clippy::too_many_arguments)]
    pub fn try_land_side_branch(
        &mut self,
        branch_id: &str,
        summary_text: Option<String>,
        direct_insert_max_chars: Option<usize>,
        switch_adopted: bool,
        replace_summary_entry_id: Option<String>,
        landed_by: Option<BranchLandedBy>,
        merge_group_id: Option<String>,
        now: &str,
    ) -> Result<BranchLandOutcome, BranchLandError> {
        let branch_idx = self
            .side_branches
            .iter()
            .position(|b| b.branch_id == branch_id && b.status != SideBranchStatus::Detached)
            .ok_or_else(|| BranchLandError::NotFound(branch_id.to_string()))?;

        let (landed_text, direct_inserted) =
            self.resolve_landed_text(branch_id, summary_text, direct_insert_max_chars)?;

        let agent_profile_id = self.side_branches[branch_idx].agent_profile_id.clone();
        let anchor_entry_id = self.side_branches[branch_idx].anchor_entry_id.clone();
        let own_existing_summary_id = self.side_branches[branch_idx].summary_entry_id.clone();
        let own_existing_mg = self.side_branches[branch_idx].merge_group_id.clone();
        let (src_model_id, src_model_label, src_usage, src_duration_ms) =
            self.latest_branch_assistant_metadata(branch_id);

        // Collect ALL landed sibling summary entry IDs at the same anchor when switching adopted
        // so that 2+ previously landed siblings leave zero orphaned mainline entries.
        let sibling_summary_ids: Vec<String> = if switch_adopted {
            self.side_branches
                .iter()
                .filter_map(|b| {
                    if b.branch_id != branch_id
                        && b.anchor_entry_id == anchor_entry_id
                        && b.status == SideBranchStatus::Landed
                    {
                        b.summary_entry_id.clone()
                    } else {
                        None
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        let first_sibling_summary_id = sibling_summary_ids.first().cloned();
        let target_replace_id = replace_summary_entry_id
            .or(own_existing_summary_id)
            .or(first_sibling_summary_id);

        let existing_entry_idx = target_replace_id.as_deref().and_then(|eid| {
            self.entries
                .iter()
                .position(|e| entry_id_of(e) == eid && !entry_is_detached(e))
        });

        let replaced_existing_id =
            existing_entry_idx.map(|eidx| entry_id_of(&self.entries[eidx]).to_string());

        // Any other landed sibling summary entry NOT being overwritten in place must be detached.
        let extra_detach_ids: Vec<String> = sibling_summary_ids
            .into_iter()
            .filter(|sid| replaced_existing_id.as_deref() != Some(sid.as_str()))
            .collect();

        let mutated_existing_mainline =
            existing_entry_idx.is_some() || !extra_detach_ids.is_empty();
        if mutated_existing_mainline {
            self.mainline_epoch = self.mainline_epoch.saturating_add(1);
            for handle in &mut self.branch_handles {
                if handle.branch_id == "main"
                    && handle.status == BranchHandleStatus::Active
                    && handle.mainline_epoch < self.mainline_epoch
                {
                    handle.status = BranchHandleStatus::Invalidated;
                }
            }
        }
        let current_epoch = self.mainline_epoch;

        let mut ops = Vec::new();
        if !extra_detach_ids.is_empty() {
            let detach_set: HashSet<&str> = extra_detach_ids.iter().map(String::as_str).collect();
            for entry in &mut self.entries {
                if !entry_is_detached(entry) && detach_set.contains(entry_id_of(entry)) {
                    set_entry_detached(entry, true, Some(current_epoch));
                    ops.push(TranscriptDeltaOp::EntryUpdate {
                        entry_id: entry_id_of(entry).to_string(),
                        entry: entry.clone(),
                    });
                }
            }
        }

        // Resolve converged mergeGroupId (`#1`): whenever 2+ sibling branches at the same
        // anchor_entry_id are landed together, mint or reuse ONE shared merge_group_id and
        // back-stamp existing landed siblings (emitting EntryUpdate + SideBranchesReplace).
        let explicit_mg = normalize_merge_group_id(merge_group_id);
        let resolved_merge_group_id: Option<String> = if switch_adopted {
            explicit_mg
        } else {
            let other_landed_indices: Vec<usize> = self
                .side_branches
                .iter()
                .enumerate()
                .filter_map(|(i, b)| {
                    if b.branch_id != branch_id
                        && b.anchor_entry_id == anchor_entry_id
                        && b.status == SideBranchStatus::Landed
                    {
                        Some(i)
                    } else {
                        None
                    }
                })
                .collect();
            if !other_landed_indices.is_empty() {
                let shared_mg = explicit_mg
                    .or_else(|| {
                        other_landed_indices
                            .iter()
                            .find_map(|&i| self.side_branches[i].merge_group_id.clone())
                    })
                    .or(own_existing_mg)
                    .unwrap_or_else(mint_merge_group_id);
                let mut sibling_summary_ids_to_stamp = Vec::new();
                for &sidx in &other_landed_indices {
                    if self.side_branches[sidx].merge_group_id.as_deref()
                        != Some(shared_mg.as_str())
                    {
                        self.side_branches[sidx].merge_group_id = Some(shared_mg.clone());
                        self.side_branches[sidx].updated_at = Some(now.to_string());
                    }
                    if let Some(sid) = self.side_branches[sidx].summary_entry_id.clone() {
                        sibling_summary_ids_to_stamp.push(sid);
                    }
                }
                for sid in sibling_summary_ids_to_stamp {
                    if let Some(entry) = self
                        .entries
                        .iter_mut()
                        .find(|e| entry_id_of(e) == sid && !entry_is_detached(e))
                    {
                        if set_entry_merge_group_id(entry, Some(shared_mg.clone())) {
                            ops.push(TranscriptDeltaOp::EntryUpdate {
                                entry_id: sid,
                                entry: entry.clone(),
                            });
                        }
                    }
                }
                Some(shared_mg)
            } else {
                explicit_mg
            }
        };

        let (summary_entry_id, summary_entry, replaced_existing, primary_op) =
            if let Some(eidx) = existing_entry_idx {
                let eid = entry_id_of(&self.entries[eidx]).to_string();
                let updated = TranscriptEntry::AssistantMessage {
                    id: eid.clone(),
                    timestamp: now.to_string(),
                    text: landed_text,
                    is_streaming: false,
                    message_id: None,
                    agent_id: Some(agent_profile_id.clone()),
                    model_id: src_model_id,
                    model_label: src_model_label,
                    turn_usage: if direct_inserted { src_usage } else { None },
                    turn_duration_ms: if direct_inserted {
                        src_duration_ms
                    } else {
                        None
                    },
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: Some(branch_id.to_string()),
                    landed_by,
                    merge_group_id: resolved_merge_group_id.clone(),
                };
                self.entries[eidx] = updated.clone();
                (
                    eid.clone(),
                    updated.clone(),
                    true,
                    TranscriptDeltaOp::EntryUpdate {
                        entry_id: eid,
                        entry: updated,
                    },
                )
            } else {
                let eid = self.next_entry_id("land");
                let created = TranscriptEntry::AssistantMessage {
                    id: eid.clone(),
                    timestamp: now.to_string(),
                    text: landed_text,
                    is_streaming: false,
                    message_id: None,
                    agent_id: Some(agent_profile_id.clone()),
                    model_id: src_model_id,
                    model_label: src_model_label,
                    turn_usage: if direct_inserted { src_usage } else { None },
                    turn_duration_ms: if direct_inserted {
                        src_duration_ms
                    } else {
                        None
                    },
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: Some(branch_id.to_string()),
                    landed_by,
                    merge_group_id: resolved_merge_group_id.clone(),
                };
                self.entries.push(created.clone());
                (
                    eid,
                    created.clone(),
                    false,
                    TranscriptDeltaOp::EntryAppend { entry: created },
                )
            };
        ops.push(primary_op);

        if switch_adopted {
            for sibling in &mut self.side_branches {
                if sibling.branch_id != branch_id
                    && sibling.anchor_entry_id == anchor_entry_id
                    && sibling.status == SideBranchStatus::Landed
                {
                    sibling.status = SideBranchStatus::Active;
                    sibling.summary_entry_id = None;
                    sibling.landed_by = None;
                    sibling.merge_group_id = None;
                    sibling.updated_at = Some(now.to_string());
                }
            }
        }

        if let Some(branch) = self.side_branches.get_mut(branch_idx) {
            branch.status = SideBranchStatus::Landed;
            branch.summary_entry_id = Some(summary_entry_id.clone());
            branch.landed_by = landed_by;
            branch.merge_group_id = resolved_merge_group_id.clone();
            branch.has_unlanded_updates = false;
            branch.updated_at = Some(now.to_string());
        }
        if !self
            .header
            .participating_agent_ids
            .iter()
            .any(|p| p == &agent_profile_id)
        {
            self.header
                .participating_agent_ids
                .push(agent_profile_id.clone());
        }
        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();

        ops.push(TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        });
        if mutated_existing_mainline {
            ops.push(TranscriptDeltaOp::BranchHandlesReplace {
                branch_handles: self.branch_handles.clone(),
            });
        }

        Ok(BranchLandOutcome {
            summary_entry,
            summary_entry_id,
            direct_inserted,
            replaced_existing,
            mutated_existing_mainline,
            mainline_epoch: current_epoch,
            merge_group_id: resolved_merge_group_id,
            agent_profile_id,
            ops,
        })
    }

    /// Backward-compatible wrapper around [`Self::try_land_side_branch`].
    pub fn land_side_branch(
        &mut self,
        branch_id: &str,
        summary_text: Option<String>,
        direct_insert_max_chars: Option<usize>,
        switch_adopted: bool,
        replace_summary_entry_id: Option<String>,
        now: &str,
    ) -> Option<BranchLandOutcome> {
        self.try_land_side_branch(
            branch_id,
            summary_text,
            direct_insert_max_chars,
            switch_adopted,
            replace_summary_entry_id,
            None,
            None,
            now,
        )
        .ok()
    }

    /// Atomically lands multiple side branches onto `main` in exact caller-specified order
    /// (`session.branch.land_batch`, ADR 0007).
    ///
    /// Pre-validates all requested branches before mutating state so partial failures cannot
    /// leave half-landed state. When `switch_adopted == true`, detaches ALL previously landed
    /// siblings at any touched anchor that are NOT part of `branch_ids` and increments
    /// `mainline_epoch` once. Whenever 2+ sibling branches share an `anchor_entry_id`, mints or
    /// reuses ONE shared `merge_group_id` across all landed siblings and their mainline entries.
    #[allow(clippy::too_many_arguments)]
    pub fn try_land_side_branches_batch(
        &mut self,
        branch_ids: &[String],
        summary_texts: &BTreeMap<String, String>,
        direct_insert_max_chars: Option<usize>,
        switch_adopted: bool,
        landed_by: Option<BranchLandedBy>,
        merge_group_id: Option<String>,
        now: &str,
    ) -> Result<BranchLandBatchOutcome, BranchLandError> {
        let mut ordered_ids: Vec<String> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();
        for bid in branch_ids {
            let trimmed = bid.trim();
            if !trimmed.is_empty() && seen.insert(trimmed.to_string()) {
                ordered_ids.push(trimmed.to_string());
            }
        }
        if ordered_ids.is_empty() {
            return Err(BranchLandError::NotFound(String::new()));
        }

        // Pre-validate every requested branch before mutating anything.
        struct PreparedItem {
            branch_id: String,
            anchor_entry_id: String,
            agent_profile_id: String,
            own_existing_summary_id: Option<String>,
            own_existing_mg: Option<String>,
            landed_text: String,
            direct_inserted: bool,
            model_id: Option<String>,
            model_label: Option<String>,
            turn_usage: Option<TokenUsage>,
            turn_duration_ms: Option<u64>,
        }
        let mut prepared = Vec::with_capacity(ordered_ids.len());
        let mut touched_anchors = HashSet::new();
        for bid in &ordered_ids {
            let Some(branch) = self
                .side_branches
                .iter()
                .find(|b| b.branch_id == *bid && b.status != SideBranchStatus::Detached)
            else {
                return Err(BranchLandError::NotFound(bid.clone()));
            };
            let explicit = summary_texts.get(bid).cloned();
            let (landed_text, direct_inserted) =
                self.resolve_landed_text(bid, explicit, direct_insert_max_chars)?;
            let (model_id, model_label, turn_usage, turn_duration_ms) =
                self.latest_branch_assistant_metadata(bid);
            touched_anchors.insert(branch.anchor_entry_id.clone());
            prepared.push(PreparedItem {
                branch_id: bid.clone(),
                anchor_entry_id: branch.anchor_entry_id.clone(),
                agent_profile_id: branch.agent_profile_id.clone(),
                own_existing_summary_id: branch.summary_entry_id.clone(),
                own_existing_mg: branch.merge_group_id.clone(),
                landed_text,
                direct_inserted,
                model_id,
                model_label,
                turn_usage,
                turn_duration_ms,
            });
        }

        let selected_set: HashSet<&str> = ordered_ids.iter().map(String::as_str).collect();
        let mut superseded_summary_ids: Vec<String> = Vec::new();
        if switch_adopted {
            for sibling in &self.side_branches {
                if !selected_set.contains(sibling.branch_id.as_str())
                    && touched_anchors.contains(&sibling.anchor_entry_id)
                    && sibling.status == SideBranchStatus::Landed
                {
                    if let Some(sid) = &sibling.summary_entry_id {
                        superseded_summary_ids.push(sid.clone());
                    }
                }
            }
        }

        let any_in_place_reland = prepared.iter().any(|item| {
            item.own_existing_summary_id.as_deref().is_some_and(|eid| {
                self.entries
                    .iter()
                    .any(|e| entry_id_of(e) == eid && !entry_is_detached(e))
            })
        });
        let mutated_existing_mainline = any_in_place_reland || !superseded_summary_ids.is_empty();
        if mutated_existing_mainline {
            self.mainline_epoch = self.mainline_epoch.saturating_add(1);
            for handle in &mut self.branch_handles {
                if handle.branch_id == "main"
                    && handle.status == BranchHandleStatus::Active
                    && handle.mainline_epoch < self.mainline_epoch
                {
                    handle.status = BranchHandleStatus::Invalidated;
                }
            }
        }
        let current_epoch = self.mainline_epoch;

        let mut ops = Vec::new();
        if !superseded_summary_ids.is_empty() {
            let detach_set: HashSet<&str> =
                superseded_summary_ids.iter().map(String::as_str).collect();
            for entry in &mut self.entries {
                if !entry_is_detached(entry) && detach_set.contains(entry_id_of(entry)) {
                    set_entry_detached(entry, true, Some(current_epoch));
                    ops.push(TranscriptDeltaOp::EntryUpdate {
                        entry_id: entry_id_of(entry).to_string(),
                        entry: entry.clone(),
                    });
                }
            }
        }

        if switch_adopted {
            for sibling in &mut self.side_branches {
                if !selected_set.contains(sibling.branch_id.as_str())
                    && touched_anchors.contains(&sibling.anchor_entry_id)
                    && sibling.status == SideBranchStatus::Landed
                {
                    sibling.status = SideBranchStatus::Active;
                    sibling.summary_entry_id = None;
                    sibling.landed_by = None;
                    sibling.merge_group_id = None;
                    sibling.updated_at = Some(now.to_string());
                }
            }
        }

        // Resolve per-anchor converged mergeGroupId (`#1`).
        let explicit_mg = normalize_merge_group_id(merge_group_id);
        let single_anchor = touched_anchors.len() == 1;
        let mut anchor_merge_groups: BTreeMap<String, Option<String>> = BTreeMap::new();
        for anchor in &touched_anchors {
            let batch_count = prepared
                .iter()
                .filter(|it| it.anchor_entry_id == *anchor)
                .count();
            let existing_sibling_indices: Vec<usize> = if switch_adopted {
                Vec::new()
            } else {
                self.side_branches
                    .iter()
                    .enumerate()
                    .filter_map(|(i, b)| {
                        if !selected_set.contains(b.branch_id.as_str())
                            && b.anchor_entry_id == *anchor
                            && b.status == SideBranchStatus::Landed
                        {
                            Some(i)
                        } else {
                            None
                        }
                    })
                    .collect()
            };
            let total_landed = batch_count + existing_sibling_indices.len();
            if total_landed >= 2 || (single_anchor && explicit_mg.is_some()) {
                let shared_mg = (if single_anchor {
                    explicit_mg.clone()
                } else {
                    None
                })
                .or_else(|| {
                    existing_sibling_indices
                        .iter()
                        .find_map(|&i| self.side_branches[i].merge_group_id.clone())
                })
                .or_else(|| {
                    prepared
                        .iter()
                        .filter(|it| it.anchor_entry_id == *anchor)
                        .find_map(|it| it.own_existing_mg.clone())
                })
                .unwrap_or_else(mint_merge_group_id);

                let mut sibling_summary_ids_to_stamp = Vec::new();
                for &sidx in &existing_sibling_indices {
                    if self.side_branches[sidx].merge_group_id.as_deref()
                        != Some(shared_mg.as_str())
                    {
                        self.side_branches[sidx].merge_group_id = Some(shared_mg.clone());
                        self.side_branches[sidx].updated_at = Some(now.to_string());
                    }
                    if let Some(sid) = self.side_branches[sidx].summary_entry_id.clone() {
                        sibling_summary_ids_to_stamp.push(sid);
                    }
                }
                for sid in sibling_summary_ids_to_stamp {
                    if let Some(entry) = self
                        .entries
                        .iter_mut()
                        .find(|e| entry_id_of(e) == sid && !entry_is_detached(e))
                    {
                        if set_entry_merge_group_id(entry, Some(shared_mg.clone())) {
                            ops.push(TranscriptDeltaOp::EntryUpdate {
                                entry_id: sid,
                                entry: entry.clone(),
                            });
                        }
                    }
                }
                anchor_merge_groups.insert(anchor.clone(), Some(shared_mg));
            } else {
                anchor_merge_groups.insert(anchor.clone(), None);
            }
        }

        let mut primary_merge_group_id: Option<String> = None;
        let mut items = Vec::with_capacity(prepared.len());
        for item in prepared {
            let item_mg = anchor_merge_groups
                .get(&item.anchor_entry_id)
                .cloned()
                .flatten();
            if primary_merge_group_id.is_none() && item_mg.is_some() {
                primary_merge_group_id = item_mg.clone();
            }
            let existing_idx = item.own_existing_summary_id.as_deref().and_then(|eid| {
                self.entries
                    .iter()
                    .position(|e| entry_id_of(e) == eid && !entry_is_detached(e))
            });
            let (summary_entry_id, replaced_existing) = if let Some(eidx) = existing_idx {
                let eid = entry_id_of(&self.entries[eidx]).to_string();
                let updated = TranscriptEntry::AssistantMessage {
                    id: eid.clone(),
                    timestamp: now.to_string(),
                    text: item.landed_text,
                    is_streaming: false,
                    message_id: None,
                    agent_id: Some(item.agent_profile_id.clone()),
                    model_id: item.model_id,
                    model_label: item.model_label,
                    turn_usage: if item.direct_inserted {
                        item.turn_usage
                    } else {
                        None
                    },
                    turn_duration_ms: if item.direct_inserted {
                        item.turn_duration_ms
                    } else {
                        None
                    },
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: Some(item.branch_id.clone()),
                    landed_by,
                    merge_group_id: item_mg.clone(),
                };
                self.entries[eidx] = updated.clone();
                ops.push(TranscriptDeltaOp::EntryUpdate {
                    entry_id: eid.clone(),
                    entry: updated,
                });
                (eid, true)
            } else {
                let eid = self.next_entry_id("land");
                let created = TranscriptEntry::AssistantMessage {
                    id: eid.clone(),
                    timestamp: now.to_string(),
                    text: item.landed_text,
                    is_streaming: false,
                    message_id: None,
                    agent_id: Some(item.agent_profile_id.clone()),
                    model_id: item.model_id,
                    model_label: item.model_label,
                    turn_usage: if item.direct_inserted {
                        item.turn_usage
                    } else {
                        None
                    },
                    turn_duration_ms: if item.direct_inserted {
                        item.turn_duration_ms
                    } else {
                        None
                    },
                    branch_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: Some(item.branch_id.clone()),
                    landed_by,
                    merge_group_id: item_mg.clone(),
                };
                self.entries.push(created.clone());
                ops.push(TranscriptDeltaOp::EntryAppend { entry: created });
                (eid, false)
            };

            if let Some(branch) = self
                .side_branches
                .iter_mut()
                .find(|b| b.branch_id == item.branch_id)
            {
                branch.status = SideBranchStatus::Landed;
                branch.summary_entry_id = Some(summary_entry_id.clone());
                branch.landed_by = landed_by;
                branch.merge_group_id = item_mg;
                branch.has_unlanded_updates = false;
                branch.updated_at = Some(now.to_string());
            }
            if !self
                .header
                .participating_agent_ids
                .iter()
                .any(|p| p == &item.agent_profile_id)
            {
                self.header
                    .participating_agent_ids
                    .push(item.agent_profile_id.clone());
            }
            items.push(BranchLandBatchItemOutcome {
                branch_id: item.branch_id,
                summary_entry_id,
                direct_inserted: item.direct_inserted,
                replaced_existing,
                agent_profile_id: item.agent_profile_id,
            });
        }

        self.header.updated_at = Some(now.to_string());
        self.refresh_branch_header_fields();
        ops.push(TranscriptDeltaOp::SideBranchesReplace {
            side_branches: self.side_branches.clone(),
        });
        if mutated_existing_mainline {
            ops.push(TranscriptDeltaOp::BranchHandlesReplace {
                branch_handles: self.branch_handles.clone(),
            });
        }

        Ok(BranchLandBatchOutcome {
            items,
            mutated_existing_mainline,
            mainline_epoch: current_epoch,
            merge_group_id: primary_merge_group_id,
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
        self.side_branches[branch_idx].turn_status = Some(BranchTurnStatus::Idle);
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

    /// Pull-on-demand mainline delta, sibling summary index, and optional sibling
    /// peer-awareness transcript read (`session.branch.peek`, ADR 0007 M2/M3).
    pub fn peek_branch(
        &self,
        branch_id: Option<&str>,
        since_entry_id: Option<&str>,
        include_sibling_summaries: bool,
        read_branch_id: Option<&str>,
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
                    let message_count = self
                        .entries
                        .iter()
                        .filter(|e| {
                            !entry_is_detached(e)
                                && entry_branch_id(e) == Some(b.branch_id.as_str())
                        })
                        .count() as u32;

                    let preview_entry = b
                        .summary_entry_id
                        .as_deref()
                        .and_then(|sid| {
                            self.entries
                                .iter()
                                .find(|e| entry_id_of(e) == sid && !entry_is_detached(e))
                        })
                        .or_else(|| {
                            self.entries.iter().rev().find(|e| {
                                matches!(
                                    e,
                                    TranscriptEntry::AssistantMessage {
                                        branch_id: Some(bid),
                                        detached: false,
                                        text,
                                        ..
                                    } if bid == &b.branch_id && !text.trim().is_empty()
                                )
                            })
                        });

                    let preview = preview_entry.map(|e| {
                        let raw = entry_searchable_text(e);
                        let trimmed = raw.trim();
                        if trimmed.chars().count() > 240 {
                            truncate_clean_boundary(trimmed, 240)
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
                        turn_status: b.turn_status.or(Some(BranchTurnStatus::Idle)),
                        message_count: Some(message_count),
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        let peer_entries = match read_branch_id.filter(|s| !s.trim().is_empty()) {
            Some(target_bid) => self
                .entries
                .iter()
                .filter(|e| !entry_is_detached(e) && entry_branch_id(e) == Some(target_bid))
                .cloned()
                .collect(),
            None => Vec::new(),
        };

        BranchPeekData {
            mainline_epoch: self.mainline_epoch,
            mainline_delta,
            sibling_summaries,
            peer_entries,
        }
    }
}
