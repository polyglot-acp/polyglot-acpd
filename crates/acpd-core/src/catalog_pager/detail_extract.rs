//! Deterministic extraction of ordered [`RawDetailPart`] lists from tool calls, thoughts,
//! local shell runs, and pending approval payloads (`ADR 0007 §4.5, §4.7`).

use std::collections::HashMap;

use serde_json::Value;

use crate::acp::{ContentBlock, ToolCallContent};
use crate::hub::{
    ApprovalKind, ApprovalRequestedEvent, DetailTextEncoding, EntryAssetSource,
    PendingPermissionPayload, ToolFileChangeSummary, ToolOutputOrigin,
};
use crate::transfer::{base64_decoded_byte_size, sha256_base64_hex_and_size};

use super::assets::dedup_raw_output_exact_images;
use super::detail_part::{encode_detail_value, RawDetailPart};
use super::diff_summary::{count_diff_lines, extract_changed_files};

/// Deterministic extraction order (`ADR 0007 §4.5`):
/// `tool_input` -> `terminal` -> `diff` -> `tool_output` -> `image`.
pub(super) fn extract_tool_call_parts(
    session_id: &str,
    entry_id: &str,
    trace_entry_id: Option<&str>,
    raw_input: Option<&Value>,
    raw_output: Option<&Value>,
    content: &[ToolCallContent],
) -> Vec<RawDetailPart> {
    let mut parts = Vec::new();

    // 1. `tool_input`
    if let Some(val) = raw_input.filter(|v| !v.is_null()) {
        let (encoding, data) = encode_detail_value(val);
        if !data.is_empty() {
            parts.push(RawDetailPart::ToolInput { encoding, data });
        }
    }

    // Pre-scan images in `content[]` to build exact-match base64 -> assetId dedup map (`ADR 0007 §2.1`).
    let mut exact_image_refs: HashMap<&str, String> = HashMap::new();
    let mut image_parts: Vec<RawDetailPart> = Vec::new();
    let mut terminal_parts: Vec<RawDetailPart> = Vec::new();
    let mut diff_parts: Vec<RawDetailPart> = Vec::new();
    let mut content_text_outputs: Vec<RawDetailPart> = Vec::new();

    let mut img_idx = 0usize;
    for block in content {
        match block {
            ToolCallContent::Terminal {
                terminal_id,
                command,
                output,
                exit_code,
            } => {
                terminal_parts.push(RawDetailPart::Terminal {
                    terminal_id: terminal_id.clone(),
                    command: command.clone(),
                    exit_code: *exit_code,
                    output: output.clone().unwrap_or_default(),
                });
            }
            ToolCallContent::Diff {
                path,
                old_text,
                new_text,
            } => {
                let (added_lines, removed_lines) = count_diff_lines(old_text.as_deref(), new_text);
                let is_deleted = old_text.is_some() && new_text.is_empty();
                diff_parts.push(RawDetailPart::Diff {
                    path: path.clone(),
                    is_deleted,
                    added_lines,
                    removed_lines,
                    old_text: old_text.clone(),
                    new_text: new_text.clone(),
                });
            }
            ToolCallContent::Content { content: cb } => match cb {
                ContentBlock::Image {
                    data, mime_type, ..
                } => {
                    let asset_id = format!("img-{img_idx}");
                    img_idx += 1;
                    if !data.is_empty() {
                        exact_image_refs
                            .entry(data.as_str())
                            .or_insert_with(|| asset_id.clone());
                    }
                    let (sha256, byte_size) = match sha256_base64_hex_and_size(data) {
                        Ok((hex, sz)) => (Some(hex), sz),
                        Err(_) => (None, base64_decoded_byte_size(data).unwrap_or(0)),
                    };
                    image_parts.push(RawDetailPart::Image {
                        asset_id: asset_id.clone(),
                        mime_type: if mime_type.trim().is_empty() {
                            "application/octet-stream".to_string()
                        } else {
                            mime_type.clone()
                        },
                        byte_size,
                        sha256,
                        source: EntryAssetSource::new(
                            session_id,
                            entry_id,
                            trace_entry_id.map(str::to_string),
                            asset_id,
                        ),
                    });
                }
                ContentBlock::Text { text } => {
                    if !text.is_empty() {
                        content_text_outputs.push(RawDetailPart::ToolOutput {
                            origin: ToolOutputOrigin::ContentText,
                            encoding: DetailTextEncoding::Text,
                            data: text.clone(),
                        });
                    }
                }
                ContentBlock::Resource { resource } => {
                    if let Some(ref text) = resource.text {
                        if !text.is_empty() {
                            content_text_outputs.push(RawDetailPart::ToolOutput {
                                origin: ToolOutputOrigin::ContentText,
                                encoding: DetailTextEncoding::Text,
                                data: text.clone(),
                            });
                        }
                    }
                }
                ContentBlock::ResourceLink { uri, name, .. } => {
                    let summary = format!("{name} ({uri})");
                    content_text_outputs.push(RawDetailPart::ToolOutput {
                        origin: ToolOutputOrigin::ContentText,
                        encoding: DetailTextEncoding::Text,
                        data: summary,
                    });
                }
            },
            ToolCallContent::Session { .. } => {}
        }
    }

    // 2. `terminal`
    parts.extend(terminal_parts);
    // 3. `diff`
    parts.extend(diff_parts);
    // 4. `tool_output` (text content blocks + exact-match deduplicated `rawOutput`)
    parts.extend(content_text_outputs);
    if let Some(val) = raw_output.filter(|v| !v.is_null()) {
        let deduped = if exact_image_refs.is_empty() {
            val.clone()
        } else {
            dedup_raw_output_exact_images(val, &exact_image_refs)
        };
        let (encoding, data) = encode_detail_value(&deduped);
        if !data.is_empty() {
            parts.push(RawDetailPart::ToolOutput {
                origin: ToolOutputOrigin::RawOutput,
                encoding,
                data,
            });
        }
    }
    // 5. `image`
    parts.extend(image_parts);

    parts
}

pub(super) fn extract_thought_parts(text: &str) -> Vec<RawDetailPart> {
    if text.is_empty() {
        Vec::new()
    } else {
        vec![RawDetailPart::Thought {
            text: text.to_string(),
        }]
    }
}

pub(super) fn extract_local_shell_parts(stdout: &str, stderr: &str) -> Vec<RawDetailPart> {
    let mut parts = Vec::new();
    if !stdout.is_empty() {
        parts.push(RawDetailPart::ShellStdout {
            data: stdout.to_string(),
        });
    }
    if !stderr.is_empty() {
        parts.push(RawDetailPart::ShellStderr {
            data: stderr.to_string(),
        });
    }
    parts
}

pub(super) fn extract_approval_parts(
    session_id: &str,
    approval: &ApprovalRequestedEvent,
) -> Vec<RawDetailPart> {
    match approval.kind {
        ApprovalKind::Permission => approval
            .permission
            .as_ref()
            .map(|p| extract_permission_parts(session_id, &approval.approval_id, p))
            .unwrap_or_default(),
        ApprovalKind::Question | ApprovalKind::CrossSessionDispatch => Vec::new(),
    }
}

pub(super) fn extract_permission_parts(
    session_id: &str,
    approval_id: &str,
    perm: &PendingPermissionPayload,
) -> Vec<RawDetailPart> {
    let tc = &perm.tool_call;
    let raw_input = tc.get("rawInput");
    let raw_output = tc.get("rawOutput");
    let content: Vec<ToolCallContent> = tc
        .get("content")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| serde_json::from_value::<ToolCallContent>(item.clone()).ok())
                .collect()
        })
        .unwrap_or_default();

    let mut parts = extract_tool_call_parts(
        session_id,
        approval_id,
        None,
        raw_input,
        raw_output,
        &content,
    );
    if parts.is_empty() && !tc.is_null() {
        let (encoding, data) = encode_detail_value(tc);
        if !data.is_empty() && data != "{}" {
            parts.push(RawDetailPart::ToolInput { encoding, data });
        }
    }
    parts
}

pub(super) fn extract_permission_changed_files(
    perm: &PendingPermissionPayload,
) -> Vec<ToolFileChangeSummary> {
    let content: Vec<ToolCallContent> = perm
        .tool_call
        .get("content")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| serde_json::from_value::<ToolCallContent>(item.clone()).ok())
                .collect()
        })
        .unwrap_or_default();
    extract_changed_files(&content)
}
