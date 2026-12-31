//! Linear mainline anchor prompts, reset (`session.mainline.reset`), and lossless undo
//! (`session.mainline.undo_reset`, `ADR 0007`).
//!
//! Pure synchronous state transitions operating solely on [`SessionState`]; zero I/O or async.
//!
//! - **Upstream callers:** `crate::engine::branch` (`runtime::branch`), `crate::state::tests`.
//! - **Downstream callees:** `crate::hub` wire types and `crate::state` entry helpers.

use std::collections::HashSet;

use crate::hub::{
    BranchHandleStatus, BranchLandedBy, BranchTurnStatus, PromptAttachmentSummary,
    SideBranchStatus, TranscriptDeltaOp, TranscriptEntry,
};

use super::{
    derive_prompt_fallback_title, entry_branch_id, entry_id_of, entry_is_detached,
    entry_subagent_id, is_placeholder_title, set_entry_detached, SessionState,
};

/// Failure modes when resetting canonical `main` back to an anchor entry (`ADR 0007 v2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MainlineResetError {
    /// Anchor entry does not exist on active canonical mainline.
    AnchorNotFound(String),
    /// `include_anchor == true` targeted the very first active mainline entry, which would empty the session.
    CannotResetFirstTurn(String),
}

/// Pre-reset landed state of a surviving branch whose mainline summary entry was detached (`ADR 0007 v2 #14`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnlandedBranchSnapshot {
    /// Identifier of the surviving side branch reverted to `Active`.
    pub branch_id: String,
    /// Branch lifecycle status prior to the reset (`Landed` or `Active`).
    pub previous_status: SideBranchStatus,
    /// Detached mainline summary entry ID previously linked to this branch.
    pub summary_entry_id: Option<String>,
    /// Actor that originally landed the branch (restored on undo).
    pub landed_by: Option<BranchLandedBy>,
    /// Merge group identifier previously shared with sibling landed entries.
    pub merge_group_id: Option<String>,
    /// Whether the branch already had unlanded follow-up updates before the reset.
    pub has_unlanded_updates: bool,
}

/// Saved pre-reset snapshot allowing lossless `session.mainline.undo_reset` (`ADR 0007`).
#[derive(Debug, Clone, PartialEq)]
pub struct MainlineResetUndoSnapshot {
    /// `mainline_epoch` immediately before the reset executed.
    pub previous_epoch: u64,
    /// `mainline_epoch` stamped onto every detached entry and branch tombstone.
    pub reset_epoch: u64,
    /// Ordered IDs of entries flipped to `detached = true` by the reset.
    pub detached_entry_ids: Vec<String>,
    /// Branches detached by the reset paired with their prior status for restoration.
    pub detached_branch_previous_statuses: Vec<(String, SideBranchStatus)>,
    /// Surviving branches reverted from `Landed` to `Active` because their summary entry was detached.
    pub unlanded_branches: Vec<UnlandedBranchSnapshot>,
}

/// Summary returned by [`SessionState::try_reset_mainline`] / [`SessionState::reset_mainline`] (`ADR 0007`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MainlineResetOutcome {
    /// `mainline_epoch` before the reset.
    pub previous_epoch: u64,
    /// Active `mainline_epoch` after the reset (unchanged if `no_op == true`).
    pub mainline_epoch: u64,
    /// Entry IDs marked `detached = true` during this reset.
    pub detached_entry_ids: Vec<String>,
    /// Side-branch IDs marked `SideBranchStatus::Detached` because their anchor was detached.
    pub detached_branch_ids: Vec<String>,
    /// Surviving side-branch IDs reverted from `Landed` back to `Active`.
    pub unlanded_branch_ids: Vec<String>,
    /// Upstream `branch_handles` keys invalidated by the epoch bump.
    pub invalidated_handle_keys: Vec<String>,
    /// `true` when the anchor was already at the latest mainline tip and nothing changed.
    pub no_op: bool,
}

/// Summary returned by [`SessionState::undo_mainline_reset`] (`ADR 0007`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MainlineUndoOutcome {
    /// Original pre-reset epoch recorded in the undo snapshot.
    pub restored_epoch: u64,
    /// New forward-monotonic `mainline_epoch` after undo (prevents stale upstream handle reuse).
    pub mainline_epoch: u64,
    /// Entry IDs restored back to `detached = false`.
    pub restored_entry_ids: Vec<String>,
    /// Side-branch IDs whose status/landing metadata were restored.
    pub restored_branch_ids: Vec<String>,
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
            turn_meta: None,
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
            .filter(|e| {
                !entry_is_detached(e)
                    && entry_branch_id(e).is_none()
                    && entry_subagent_id(e).is_none()
            })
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
                    && entry_subagent_id(e).is_none()
            })
            .ok_or_else(|| MainlineResetError::AnchorNotFound(anchor_entry_id.to_string()))?;

        if include_anchor {
            let has_prior_active_mainline = self.entries[..anchor_pos].iter().any(|e| {
                !entry_is_detached(e)
                    && entry_branch_id(e).is_none()
                    && entry_subagent_id(e).is_none()
            });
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
        self.reconcile_subagents_from_entries(false);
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
        self.reconcile_subagents_from_entries(false);
        self.refresh_branch_header_fields();

        Some(MainlineUndoOutcome {
            restored_epoch: undo.previous_epoch,
            mainline_epoch: new_epoch,
            restored_entry_ids: undo.detached_entry_ids,
            restored_branch_ids,
        })
    }
}
