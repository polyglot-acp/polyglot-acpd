//! Pure O(N) diff line counting and file-change summary aggregation (`ADR 0007`).

use std::collections::{BTreeMap, HashMap};

use crate::acp::ToolCallContent;
use crate::hub::{ToolFileChangeSummary, TranscriptEntry};

pub(super) fn extract_changed_files(content: &[ToolCallContent]) -> Vec<ToolFileChangeSummary> {
    let mut out = Vec::new();
    for block in content {
        if let ToolCallContent::Diff {
            path,
            old_text,
            new_text,
        } = block
        {
            let (added_lines, removed_lines) = count_diff_lines(old_text.as_deref(), new_text);
            let is_deleted = old_text.is_some() && new_text.is_empty();
            out.push(ToolFileChangeSummary {
                path: path.clone(),
                added_lines,
                removed_lines,
                is_deleted,
            });
        }
    }
    out
}

pub(super) fn aggregate_touched_files(entries: &[TranscriptEntry]) -> Vec<ToolFileChangeSummary> {
    let mut by_path: BTreeMap<String, ToolFileChangeSummary> = BTreeMap::new();
    for entry in entries {
        if let TranscriptEntry::ToolCall { content, .. } = entry {
            for change in extract_changed_files(content) {
                let agg =
                    by_path
                        .entry(change.path.clone())
                        .or_insert_with(|| ToolFileChangeSummary {
                            path: change.path.clone(),
                            added_lines: 0,
                            removed_lines: 0,
                            is_deleted: false,
                        });
                agg.added_lines = agg.added_lines.saturating_add(change.added_lines);
                agg.removed_lines = agg.removed_lines.saturating_add(change.removed_lines);
                agg.is_deleted = change.is_deleted;
            }
        }
    }
    by_path.into_values().collect()
}

pub(super) fn count_diff_lines(old_text: Option<&str>, new_text: &str) -> (u32, u32) {
    let old_lines: Vec<&str> = old_text.map(|s| s.lines().collect()).unwrap_or_default();
    let new_lines: Vec<&str> = new_text.lines().collect();
    if old_lines.is_empty() {
        return (new_lines.len() as u32, 0);
    }
    if new_lines.is_empty() {
        return (0, old_lines.len() as u32);
    }
    // Strip common prefix and suffix for O(N) accurate added/removed line estimation.
    let mut prefix = 0usize;
    while prefix < old_lines.len()
        && prefix < new_lines.len()
        && old_lines[prefix] == new_lines[prefix]
    {
        prefix += 1;
    }
    let mut old_end = old_lines.len();
    let mut new_end = new_lines.len();
    while old_end > prefix && new_end > prefix && old_lines[old_end - 1] == new_lines[new_end - 1] {
        old_end -= 1;
        new_end -= 1;
    }
    let mut old_counts: HashMap<&str, usize> = HashMap::new();
    for line in &old_lines[prefix..old_end] {
        *old_counts.entry(*line).or_insert(0) += 1;
    }
    let mut added = 0u32;
    for line in &new_lines[prefix..new_end] {
        if let Some(cnt) = old_counts.get_mut(*line) {
            if *cnt > 0 {
                *cnt -= 1;
                continue;
            }
        }
        added = added.saturating_add(1);
    }
    let removed: u32 = old_counts.values().map(|&c| c as u32).sum();
    (added, removed)
}
