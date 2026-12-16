//! Linear mainline reset, undo, and side-branch state transitions (ADR 0007).

use crate::hub::{BranchHandleStatus, SideBranchStatus};

use super::{entry_branch_id, entry_id_of, entry_is_detached, set_entry_detached, SessionState};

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
}
