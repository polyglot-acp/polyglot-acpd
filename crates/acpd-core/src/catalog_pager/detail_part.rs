//! Normalized internal detail part representation, hashing, summarization, and forward
//! UTF-8 scalar-boundary slicing (`ADR 0007 §4.5`).

use std::collections::HashMap;

use serde_json::Value;

use crate::hub::{
    DetailKind, DetailPageItem, DetailPartSummary, DetailTextEncoding, DiffTextSection,
    DiffTextSlice, EntryAssetSource, TextByteSlice, ToolOutputOrigin,
};
use crate::transfer::Sha256;

use super::wire_budget::binary_search_forward_end;

#[derive(Debug, Clone)]
pub(super) enum RawDetailPart {
    ToolInput {
        encoding: DetailTextEncoding,
        data: String,
    },
    Terminal {
        terminal_id: String,
        command: Option<String>,
        exit_code: Option<i32>,
        output: String,
    },
    Diff {
        path: String,
        is_deleted: bool,
        added_lines: u32,
        removed_lines: u32,
        old_text: Option<String>,
        new_text: String,
    },
    ToolOutput {
        origin: ToolOutputOrigin,
        encoding: DetailTextEncoding,
        data: String,
    },
    Image {
        asset_id: String,
        mime_type: String,
        byte_size: u64,
        sha256: Option<String>,
        source: EntryAssetSource,
    },
    Thought {
        text: String,
    },
    ShellStdout {
        data: String,
    },
    ShellStderr {
        data: String,
    },
}

impl RawDetailPart {
    pub(super) fn kind(&self) -> DetailKind {
        match self {
            Self::ToolInput { .. } => DetailKind::ToolInput,
            Self::Terminal { .. } => DetailKind::Terminal,
            Self::Diff { .. } => DetailKind::Diff,
            Self::ToolOutput { .. } => DetailKind::ToolOutput,
            Self::Image { .. } => DetailKind::Image,
            Self::Thought { .. } => DetailKind::Thought,
            Self::ShellStdout { .. } => DetailKind::ShellStdout,
            Self::ShellStderr { .. } => DetailKind::ShellStderr,
        }
    }

    pub(super) fn kind_tag(&self) -> &'static str {
        match self {
            Self::ToolInput { .. } => "tool_input",
            Self::Terminal { .. } => "terminal",
            Self::Diff { .. } => "diff",
            Self::ToolOutput { .. } => "tool_output",
            Self::Image { .. } => "image",
            Self::Thought { .. } => "thought",
            Self::ShellStdout { .. } => "shell_stdout",
            Self::ShellStderr { .. } => "shell_stderr",
        }
    }

    pub(super) fn is_sliceable(&self) -> bool {
        !matches!(self, Self::Image { .. })
    }

    /// Returns `false` when resuming mid-`oldText` on a `Diff` that also has non-empty `newText`,
    /// ensuring the remaining `oldText` slice is always emitted under `section: "old"` rather than
    /// bundled ambiguously into a `section: "new"` item (`Spear R2`).
    pub(super) fn can_emit_single_remaining_item(&self, offset: usize) -> bool {
        match self {
            Self::Diff {
                old_text: Some(old),
                new_text,
                ..
            } => !(offset > 0 && offset < old.len() && !new_text.is_empty()),
            _ => true,
        }
    }

    pub(super) fn summary_byte_size(&self) -> u64 {
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => data.len() as u64,
            Self::Terminal { output, .. } => output.len() as u64,
            Self::Thought { text } => text.len() as u64,
            Self::Diff {
                old_text, new_text, ..
            } => (old_text.as_deref().map_or(0, str::len) + new_text.len()) as u64,
            Self::Image { byte_size, .. } => *byte_size,
        }
    }

    pub(super) fn linear_byte_len(&self) -> usize {
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => data.len(),
            Self::Terminal { output, .. } => output.len(),
            Self::Thought { text } => text.len(),
            Self::Diff {
                old_text, new_text, ..
            } => old_text.as_deref().map_or(0, str::len) + new_text.len(),
            Self::Image { .. } => 0,
        }
    }

    pub(super) fn content_sha256(&self) -> String {
        let mut h = Sha256::new();
        h.update(self.kind_tag().as_bytes());
        h.update(b"\0");
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => h.update(data.as_bytes()),
            Self::Terminal {
                terminal_id,
                command,
                exit_code,
                output,
            } => {
                h.update(terminal_id.as_bytes());
                h.update(b"\0");
                if let Some(c) = command {
                    h.update(c.as_bytes());
                }
                h.update(b"\0");
                if let Some(ec) = exit_code {
                    h.update(ec.to_string().as_bytes());
                }
                h.update(b"\0");
                h.update(output.as_bytes());
            }
            Self::Diff {
                path,
                old_text,
                new_text,
                ..
            } => {
                h.update(path.as_bytes());
                h.update(b"\0");
                if let Some(old) = old_text {
                    h.update(old.as_bytes());
                }
                h.update(b"\0");
                h.update(new_text.as_bytes());
            }
            Self::Thought { text } => h.update(text.as_bytes()),
            Self::Image {
                asset_id,
                mime_type,
                byte_size,
                sha256,
                ..
            } => {
                h.update(asset_id.as_bytes());
                h.update(b"\0");
                h.update(mime_type.as_bytes());
                h.update(b"\0");
                h.update(byte_size.to_string().as_bytes());
                h.update(b"\0");
                if let Some(s) = sha256 {
                    h.update(s.as_bytes());
                }
            }
        }
        h.finalize_hex()
    }

    pub(super) fn prefix_sha256_matches(&self, prefix_len: usize, expected_full_sha: &str) -> bool {
        let mut h = Sha256::new();
        h.update(self.kind_tag().as_bytes());
        h.update(b"\0");
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => {
                if prefix_len > data.len() {
                    return false;
                }
                h.update(&data.as_bytes()[..prefix_len]);
            }
            Self::Terminal {
                terminal_id,
                command,
                exit_code,
                output,
            } => {
                if prefix_len > output.len() {
                    return false;
                }
                h.update(terminal_id.as_bytes());
                h.update(b"\0");
                if let Some(c) = command {
                    h.update(c.as_bytes());
                }
                h.update(b"\0");
                if let Some(ec) = exit_code {
                    h.update(ec.to_string().as_bytes());
                }
                h.update(b"\0");
                h.update(&output.as_bytes()[..prefix_len]);
            }
            Self::Thought { text } => {
                if prefix_len > text.len() {
                    return false;
                }
                h.update(&text.as_bytes()[..prefix_len]);
            }
            // Diffs and images do not stream via byte-prefix append.
            Self::Diff { .. } | Self::Image { .. } => return false,
        }
        h.finalize_hex() == expected_full_sha
    }

    pub(super) fn is_valid_offset(&self, offset: usize) -> bool {
        match self {
            Self::ToolInput { data, .. }
            | Self::ToolOutput { data, .. }
            | Self::ShellStdout { data }
            | Self::ShellStderr { data } => offset <= data.len() && data.is_char_boundary(offset),
            Self::Terminal { output, .. } => {
                offset <= output.len() && output.is_char_boundary(offset)
            }
            Self::Thought { text } => offset <= text.len() && text.is_char_boundary(offset),
            Self::Diff {
                old_text, new_text, ..
            } => {
                let old = old_text.as_deref().unwrap_or("");
                if offset <= old.len() {
                    old.is_char_boundary(offset)
                } else {
                    let rem = offset - old.len();
                    rem <= new_text.len() && new_text.is_char_boundary(rem)
                }
            }
            Self::Image { .. } => offset == 0,
        }
    }

    pub(super) fn build_full_remaining_item(
        &self,
        part_index: u32,
        part_generation: &str,
        replaced: bool,
        offset: usize,
    ) -> DetailPageItem {
        match self {
            Self::ToolInput { encoding, data } => {
                let slice_str = &data[offset..];
                DetailPageItem::ToolInput {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    encoding: *encoding,
                    data: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: data.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::ToolOutput {
                origin,
                encoding,
                data,
            } => {
                let slice_str = &data[offset..];
                DetailPageItem::ToolOutput {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    origin: *origin,
                    encoding: *encoding,
                    data: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: data.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::Terminal {
                terminal_id,
                command,
                exit_code,
                output,
            } => {
                let slice_str = &output[offset..];
                DetailPageItem::Terminal {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    terminal_id: terminal_id.clone(),
                    command: command.clone(),
                    exit_code: *exit_code,
                    output: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: output.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::Diff {
                path,
                is_deleted,
                added_lines,
                removed_lines,
                old_text,
                new_text,
            } => {
                let old = old_text.as_deref().unwrap_or("");
                let total_old = old.len() as u64;
                let total_new = new_text.len() as u64;
                if offset == 0 {
                    DetailPageItem::Diff {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        path: path.clone(),
                        is_deleted: *is_deleted,
                        added_lines: *added_lines,
                        removed_lines: *removed_lines,
                        old_text: old_text.clone(),
                        new_text: new_text.clone(),
                        slice: DiffTextSlice {
                            section: DiffTextSection::New,
                            offset_bytes: 0,
                            length_bytes: total_new,
                            total_old_bytes: total_old,
                            total_new_bytes: total_new,
                            is_complete: true,
                        },
                    }
                } else if offset < old.len() {
                    let old_rem = &old[offset..];
                    DetailPageItem::Diff {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        path: path.clone(),
                        is_deleted: *is_deleted,
                        added_lines: *added_lines,
                        removed_lines: *removed_lines,
                        old_text: Some(old_rem.to_string()),
                        new_text: String::new(),
                        slice: DiffTextSlice {
                            section: DiffTextSection::Old,
                            offset_bytes: offset as u64,
                            length_bytes: old_rem.len() as u64,
                            total_old_bytes: total_old,
                            total_new_bytes: total_new,
                            is_complete: new_text.is_empty(),
                        },
                    }
                } else {
                    let new_off = offset - old.len();
                    let new_rem = &new_text[new_off..];
                    DetailPageItem::Diff {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        path: path.clone(),
                        is_deleted: *is_deleted,
                        added_lines: *added_lines,
                        removed_lines: *removed_lines,
                        old_text: None,
                        new_text: new_rem.to_string(),
                        slice: DiffTextSlice {
                            section: DiffTextSection::New,
                            offset_bytes: new_off as u64,
                            length_bytes: new_rem.len() as u64,
                            total_old_bytes: total_old,
                            total_new_bytes: total_new,
                            is_complete: true,
                        },
                    }
                }
            }
            Self::Thought { text } => {
                let slice_str = &text[offset..];
                DetailPageItem::Thought {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    text: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: text.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::ShellStdout { data } => {
                let slice_str = &data[offset..];
                DetailPageItem::ShellStdout {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    data: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: data.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::ShellStderr { data } => {
                let slice_str = &data[offset..];
                DetailPageItem::ShellStderr {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    data: slice_str.to_string(),
                    slice: TextByteSlice {
                        offset_bytes: offset as u64,
                        length_bytes: slice_str.len() as u64,
                        total_bytes: data.len() as u64,
                        is_complete: true,
                    },
                }
            }
            Self::Image {
                asset_id,
                mime_type,
                byte_size,
                sha256,
                source,
            } => DetailPageItem::Image {
                part_index,
                part_generation: part_generation.to_string(),
                replaced,
                asset_id: asset_id.clone(),
                mime_type: mime_type.clone(),
                byte_size: *byte_size,
                width: None,
                height: None,
                sha256: sha256.clone(),
                source: source.clone(),
            },
        }
    }

    /// Binary-searches the largest UTF-8 scalar-boundary forward slice starting at `offset` that
    /// satisfies `fits(item, next_offset, is_part_done)`.
    pub(super) fn slice_forward_fitting<F>(
        &self,
        part_index: u32,
        part_generation: &str,
        replaced: bool,
        offset: usize,
        fits: F,
    ) -> Option<(DetailPageItem, usize, bool)>
    where
        F: Fn(DetailPageItem, usize, bool) -> bool,
    {
        match self {
            Self::ToolInput { encoding, data } => {
                slice_text_part_forward(data, offset, &fits, |s, slice| DetailPageItem::ToolInput {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    encoding: *encoding,
                    data: s.to_string(),
                    slice,
                })
            }
            Self::ToolOutput {
                origin,
                encoding,
                data,
            } => slice_text_part_forward(data, offset, &fits, |s, slice| {
                DetailPageItem::ToolOutput {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    origin: *origin,
                    encoding: *encoding,
                    data: s.to_string(),
                    slice,
                }
            }),
            Self::Terminal {
                terminal_id,
                command,
                exit_code,
                output,
            } => slice_text_part_forward(output, offset, &fits, |s, slice| {
                DetailPageItem::Terminal {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    terminal_id: terminal_id.clone(),
                    command: command.clone(),
                    exit_code: *exit_code,
                    output: s.to_string(),
                    slice,
                }
            }),
            Self::Thought { text } => {
                slice_text_part_forward(text, offset, &fits, |s, slice| DetailPageItem::Thought {
                    part_index,
                    part_generation: part_generation.to_string(),
                    replaced,
                    text: s.to_string(),
                    slice,
                })
            }
            Self::ShellStdout { data } => {
                slice_text_part_forward(data, offset, &fits, |s, slice| {
                    DetailPageItem::ShellStdout {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        data: s.to_string(),
                        slice,
                    }
                })
            }
            Self::ShellStderr { data } => {
                slice_text_part_forward(data, offset, &fits, |s, slice| {
                    DetailPageItem::ShellStderr {
                        part_index,
                        part_generation: part_generation.to_string(),
                        replaced,
                        data: s.to_string(),
                        slice,
                    }
                })
            }
            Self::Diff {
                path,
                is_deleted,
                added_lines,
                removed_lines,
                old_text,
                new_text,
            } => {
                let old = old_text.as_deref().unwrap_or("");
                let total_old = old.len() as u64;
                let total_new = new_text.len() as u64;

                if offset < old.len() {
                    let (end_in_old, _) = binary_search_forward_end(old, offset, |end_idx, _| {
                        let s = &old[offset..end_idx];
                        let is_done = end_idx == old.len() && new_text.is_empty();
                        let item = DetailPageItem::Diff {
                            part_index,
                            part_generation: part_generation.to_string(),
                            replaced,
                            path: path.clone(),
                            is_deleted: *is_deleted,
                            added_lines: *added_lines,
                            removed_lines: *removed_lines,
                            old_text: Some(s.to_string()),
                            new_text: String::new(),
                            slice: DiffTextSlice {
                                section: DiffTextSection::Old,
                                offset_bytes: offset as u64,
                                length_bytes: s.len() as u64,
                                total_old_bytes: total_old,
                                total_new_bytes: total_new,
                                is_complete: is_done,
                            },
                        };
                        fits(item, end_idx, is_done)
                    })?;
                    let s = &old[offset..end_in_old];
                    let is_done = end_in_old == old.len() && new_text.is_empty();
                    Some((
                        DetailPageItem::Diff {
                            part_index,
                            part_generation: part_generation.to_string(),
                            replaced,
                            path: path.clone(),
                            is_deleted: *is_deleted,
                            added_lines: *added_lines,
                            removed_lines: *removed_lines,
                            old_text: Some(s.to_string()),
                            new_text: String::new(),
                            slice: DiffTextSlice {
                                section: DiffTextSection::Old,
                                offset_bytes: offset as u64,
                                length_bytes: s.len() as u64,
                                total_old_bytes: total_old,
                                total_new_bytes: total_new,
                                is_complete: is_done,
                            },
                        },
                        end_in_old,
                        is_done,
                    ))
                } else {
                    let new_off = offset - old.len();
                    let (end_in_new, is_done) =
                        binary_search_forward_end(new_text, new_off, |end_idx, done| {
                            let s = &new_text[new_off..end_idx];
                            let item = DetailPageItem::Diff {
                                part_index,
                                part_generation: part_generation.to_string(),
                                replaced,
                                path: path.clone(),
                                is_deleted: *is_deleted,
                                added_lines: *added_lines,
                                removed_lines: *removed_lines,
                                old_text: None,
                                new_text: s.to_string(),
                                slice: DiffTextSlice {
                                    section: DiffTextSection::New,
                                    offset_bytes: new_off as u64,
                                    length_bytes: s.len() as u64,
                                    total_old_bytes: total_old,
                                    total_new_bytes: total_new,
                                    is_complete: done,
                                },
                            };
                            fits(item, old.len() + end_idx, done)
                        })?;
                    let s = &new_text[new_off..end_in_new];
                    Some((
                        DetailPageItem::Diff {
                            part_index,
                            part_generation: part_generation.to_string(),
                            replaced,
                            path: path.clone(),
                            is_deleted: *is_deleted,
                            added_lines: *added_lines,
                            removed_lines: *removed_lines,
                            old_text: None,
                            new_text: s.to_string(),
                            slice: DiffTextSlice {
                                section: DiffTextSection::New,
                                offset_bytes: new_off as u64,
                                length_bytes: s.len() as u64,
                                total_old_bytes: total_old,
                                total_new_bytes: total_new,
                                is_complete: is_done,
                            },
                        },
                        old.len() + end_in_new,
                        is_done,
                    ))
                }
            }
            Self::Image { .. } => None,
        }
    }
}

fn slice_text_part_forward<F, B>(
    text: &str,
    offset: usize,
    fits: &F,
    build: B,
) -> Option<(DetailPageItem, usize, bool)>
where
    F: Fn(DetailPageItem, usize, bool) -> bool,
    B: Fn(&str, TextByteSlice) -> DetailPageItem,
{
    let (end, done) = binary_search_forward_end(text, offset, |end_idx, is_done| {
        let s = &text[offset..end_idx];
        let slice = TextByteSlice {
            offset_bytes: offset as u64,
            length_bytes: s.len() as u64,
            total_bytes: text.len() as u64,
            is_complete: is_done,
        };
        fits(build(s, slice), end_idx, is_done)
    })?;
    let s = &text[offset..end];
    let slice = TextByteSlice {
        offset_bytes: offset as u64,
        length_bytes: s.len() as u64,
        total_bytes: text.len() as u64,
        is_complete: done,
    };
    Some((build(s, slice), end, done))
}

pub(super) fn encode_detail_value(val: &Value) -> (DetailTextEncoding, String) {
    match val {
        Value::String(s) => (DetailTextEncoding::Text, s.clone()),
        other => (
            DetailTextEncoding::Json,
            serde_json::to_string(other).unwrap_or_default(),
        ),
    }
}

pub(super) fn summarize_parts(parts: &[RawDetailPart]) -> Vec<DetailPartSummary> {
    let mut order: Vec<DetailKind> = Vec::new();
    let mut totals: HashMap<DetailKind, (u64, u32)> = HashMap::new();
    for p in parts {
        let k = p.kind();
        if !totals.contains_key(&k) {
            order.push(k);
        }
        let entry = totals.entry(k).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(p.summary_byte_size());
        entry.1 = entry.1.saturating_add(1);
    }
    order
        .into_iter()
        .map(|kind| {
            let (byte_size, count) = totals[&kind];
            DetailPartSummary {
                kind,
                byte_size,
                count,
            }
        })
        .collect()
}
