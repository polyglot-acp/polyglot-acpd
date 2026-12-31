//! Side-branch summarization eligibility, single/batch landing onto `main`, and converged
//! `mergeGroupId` stamping (`ADR 0007 M2/M3/v2`).
//!
//! Pure synchronous state transitions operating solely on [`SessionState`]; zero I/O or async.
//!
//! - **Upstream callers:** `crate::engine::branch` (`runtime::branch`), `crate::state::tests`.
//! - **Downstream callees:** `crate::config::BranchLimits`, `crate::hub` wire types, `crate::state`.

use std::collections::{BTreeMap, HashSet};

use uuid::Uuid;

use crate::acp::{TokenUsage, ToolCallStatus};
use crate::config::BranchLimits;
use crate::hub::{
    BranchHandleStatus, BranchLandedBy, SideBranchStatus, TranscriptDeltaOp, TranscriptEntry,
};

use super::{entry_id_of, entry_is_detached, set_entry_detached, SessionState};

/// Default character threshold below which a single-turn side-branch reply inserts directly onto
/// `main` without secondary summarization (`ADR 0007 §3.2`, mirrored by `config::BranchLimits`).
pub const DEFAULT_BRANCH_INLINE_MAX_CHARS: usize = 2_000;

/// Legacy constant alias preserved for backward compatibility.
pub const DEFAULT_BRANCH_DIRECT_INSERT_MAX_CHARS: usize = DEFAULT_BRANCH_INLINE_MAX_CHARS;

/// Resolves the inline direct-insert character threshold from explicit override,
/// `POLYGLOT_BRANCH_INLINE_MAX_CHARS` (`ADR 0007 §3.2`), compatibility fallback
/// `POLYGLOT_BRANCH_DIRECT_INSERT_MAX_CHARS`, or [`BranchLimits::default`].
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
    BranchLimits::default().inline_max_chars
}

/// Failure modes when landing a side branch onto `main` (`ADR 0007`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchLandError {
    /// Target branch does not exist or is already `detached`.
    NotFound(String),
    /// Branch has no executed assistant output and no explicit `summary_text`.
    EmptyBranch(String),
}

/// Summarization eligibility stats for a side branch (`ADR 0007 §3.4`, v2 `#12`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchSummarizationStats {
    /// Number of non-empty assistant turns recorded inside this branch.
    pub assistant_turns: usize,
    /// Character length of the latest assistant reply.
    pub latest_reply_chars: usize,
    /// Active inline direct-insert threshold applied to this check.
    pub inline_max_chars: usize,
    /// `true` when multi-turn (`assistant_turns > 1`) or oversized (`latest_reply_chars > inline_max_chars`).
    pub needs_summarization: bool,
}

/// Summary returned by [`SessionState::try_land_side_branch`] / [`SessionState::land_side_branch`] (`ADR 0007`).
#[derive(Debug, Clone, PartialEq)]
pub struct BranchLandOutcome {
    /// Committed mainline `AssistantMessage` entry representing the landed branch.
    pub summary_entry: TranscriptEntry,
    /// Entry ID of `summary_entry`.
    pub summary_entry_id: String,
    /// `true` when verbatim single-turn text inserted directly without truncation/summarization.
    pub direct_inserted: bool,
    /// `true` when an existing landed summary entry was updated in place (re-land).
    pub replaced_existing: bool,
    /// `true` when existing canonical mainline entries were mutated or detached (e.g. re-land or
    /// `switch_adopted`), indicating `mainline_epoch` incremented and hot mainline handles must reset.
    pub mutated_existing_mainline: bool,
    /// Canonical `mainline_epoch` after the landing commits.
    pub mainline_epoch: u64,
    /// Converged merge-group ID shared by siblings landed from the same anchor (`ADR 0007 v2 #1`).
    pub merge_group_id: Option<String>,
    /// Provider profile owning the landed branch.
    pub agent_profile_id: String,
    /// Delta operations to broadcast to subscribed clients.
    pub ops: Vec<TranscriptDeltaOp>,
}

/// Per-branch outcome inside [`BranchLandBatchOutcome`] (`ADR 0007 v2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BranchLandBatchItemOutcome {
    /// Identifier of the landed branch.
    pub branch_id: String,
    /// Mainline summary entry ID committed for this branch.
    pub summary_entry_id: String,
    /// `true` when inserted verbatim without summarization.
    pub direct_inserted: bool,
    /// `true` when replacing an existing summary entry in place.
    pub replaced_existing: bool,
    /// Provider profile owning this branch.
    pub agent_profile_id: String,
}

/// Summary returned by [`SessionState::try_land_side_branches_batch`] (`ADR 0007 v2`).
#[derive(Debug, Clone, PartialEq)]
pub struct BranchLandBatchOutcome {
    /// Ordered per-branch landing outcomes in the committed batch.
    pub items: Vec<BranchLandBatchItemOutcome>,
    /// `true` if any item mutated/detached prior mainline entries and bumped `mainline_epoch`.
    pub mutated_existing_mainline: bool,
    /// Canonical `mainline_epoch` after the batch commits.
    pub mainline_epoch: u64,
    /// Shared converged merge-group ID stamped onto all sibling items in the batch.
    pub merge_group_id: Option<String>,
    /// Combined delta operations for the whole batch.
    pub ops: Vec<TranscriptDeltaOp>,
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
pub(super) fn truncate_clean_boundary(text: &str, max_chars: usize) -> String {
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
    /// Returns the index in `self.entries` immediately after the latest non-detached
    /// `UserPrompt` belonging to `branch_id` (or `0` for initial broadcast turns that
    /// have no branch-local follow-up prompt yet).
    fn latest_branch_turn_start(&self, branch_id: &str) -> usize {
        self.entries
            .iter()
            .rposition(|e| {
                matches!(
                    e,
                    TranscriptEntry::UserPrompt {
                        branch_id: Some(bid),
                        detached: false,
                        ..
                    } if bid == branch_id
                )
            })
            .map(|idx| idx + 1)
            .unwrap_or(0)
    }

    /// Returns `true` when the latest turn in `branch_id` has at least one non-detached
    /// `AssistantMessage` with non-empty prose text.
    pub fn has_branch_assistant_reply(&self, branch_id: &str) -> bool {
        let start = self.latest_branch_turn_start(branch_id);
        self.entries[start..].iter().any(|e| match e {
            TranscriptEntry::AssistantMessage {
                text,
                branch_id: Some(bid),
                detached: false,
                ..
            } if bid == branch_id => !text.trim().is_empty(),
            _ => false,
        })
    }

    /// Returns `true` when the latest turn in `branch_id` has at least one non-detached
    /// `ToolCall` in `Failed` state.
    pub fn has_branch_failed_tool_call(&self, branch_id: &str) -> bool {
        let start = self.latest_branch_turn_start(branch_id);
        self.entries[start..].iter().any(|e| {
            matches!(
                e,
                TranscriptEntry::ToolCall {
                    status: ToolCallStatus::Failed,
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if bid == branch_id
            )
        })
    }

    /// Returns `true` when `branch_id` has any executed non-detached turn activity (a non-empty
    /// `AssistantMessage`, a `Thought`, or a `ToolCall`; `ADR 0003 §2.3`).
    pub fn has_branch_turn_activity(&self, branch_id: &str) -> bool {
        self.entries.iter().any(|e| match e {
            TranscriptEntry::AssistantMessage {
                text,
                branch_id: Some(bid),
                detached: false,
                ..
            } if bid == branch_id => !text.trim().is_empty(),
            TranscriptEntry::Thought {
                branch_id: Some(bid),
                detached: false,
                ..
            }
            | TranscriptEntry::ToolCall {
                branch_id: Some(bid),
                detached: false,
                ..
            } if bid == branch_id => true,
            _ => false,
        })
    }

    /// Collects a self-contained immutable snapshot of executed `Thought` and `ToolCall` entries
    /// from `branch_id` (`ADR 0003 §2.3`). Cloned entries are detached from the source branch
    /// (`branch_id = None`, `detached = false`) so mainline rendering stays intact across branch
    /// pruning, Cloud Worker teardown, and follow-up turns.
    fn collect_branch_landed_trace(&self, branch_id: &str) -> Vec<TranscriptEntry> {
        self.entries
            .iter()
            .filter_map(|e| match e {
                TranscriptEntry::Thought {
                    branch_id: Some(bid),
                    detached: false,
                    ..
                }
                | TranscriptEntry::ToolCall {
                    branch_id: Some(bid),
                    detached: false,
                    ..
                } if bid == branch_id => {
                    let mut cloned = e.clone();
                    match &mut cloned {
                        TranscriptEntry::Thought {
                            branch_id: b,
                            detached,
                            detached_at_epoch,
                            ..
                        }
                        | TranscriptEntry::ToolCall {
                            branch_id: b,
                            detached,
                            detached_at_epoch,
                            ..
                        } => {
                            *b = None;
                            *detached = false;
                            *detached_at_epoch = None;
                        }
                        _ => {}
                    }
                    Some(cloned)
                }
                _ => None,
            })
            .collect()
    }

    /// Computes multi-turn / oversized summarization eligibility stats for `branch_id` (`#12`).
    ///
    /// Returns `Some(...)` for any branch with executed turn activity (including tool-only or
    /// thought-only turns with zero prose, `ADR 0003 §2.3`), and `None` only for truly unstarted
    /// branches with zero assistant/thought/tool entries.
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
        let Some(latest) = branch_messages.last().copied() else {
            if self.has_branch_turn_activity(branch_id) {
                return Some(BranchSummarizationStats {
                    assistant_turns: 0,
                    latest_reply_chars: 0,
                    inline_max_chars,
                    needs_summarization: false,
                });
            }
            return None;
        };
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
        if let Some(meta) = self.entries.iter().rev().find_map(|e| match e {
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
        }) {
            return meta;
        }
        // Fallback for tool-only / thought-only turns: preserve model telemetry from the latest Thought.
        self.entries
            .iter()
            .rev()
            .find_map(|e| match e {
                TranscriptEntry::Thought {
                    branch_id: Some(bid),
                    detached: false,
                    model_id,
                    model_label,
                    ..
                } if bid == branch_id => Some((model_id.clone(), model_label.clone(), None, None)),
                _ => None,
            })
            .unwrap_or((None, None, None, None))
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
            // Logical Turn empty-check (`ADR 0003 §2.3`): a branch that executed Thoughts or
            // ToolCalls without final assistant prose is still a valid Turn and lands with its
            // frozen `landed_trace` snapshot instead of failing with `EmptyBranch`.
            if self.has_branch_turn_activity(branch_id) {
                return Ok((String::new(), true));
            }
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
        let landed_trace = self.collect_branch_landed_trace(branch_id);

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
                    subagent_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: Some(branch_id.to_string()),
                    landed_by,
                    merge_group_id: resolved_merge_group_id.clone(),
                    landed_trace,
                    turn_meta: None,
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
                    subagent_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: Some(branch_id.to_string()),
                    landed_by,
                    merge_group_id: resolved_merge_group_id.clone(),
                    landed_trace,
                    turn_meta: None,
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
            landed_trace: Vec<TranscriptEntry>,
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
            let landed_trace = self.collect_branch_landed_trace(bid);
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
                landed_trace,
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
                    subagent_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: Some(item.branch_id.clone()),
                    landed_by,
                    merge_group_id: item_mg.clone(),
                    landed_trace: item.landed_trace,
                    turn_meta: None,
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
                    subagent_id: None,
                    detached: false,
                    detached_at_epoch: None,
                    summary_of_branch_id: Some(item.branch_id.clone()),
                    landed_by,
                    merge_group_id: item_mg.clone(),
                    landed_trace: item.landed_trace,
                    turn_meta: None,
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
}
