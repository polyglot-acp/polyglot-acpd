//! Hub Protocol v1 attachment-to-ACP `ContentBlock` conversion (Layer 0).
//!
//! # Callers (upstream)
//! - `crate::runtime::prompt::dispatch` (`handle_prompt_send`)
//! - `crate::runtime::branch::dispatch` (`handle_branch_broadcast` / `handle_branch_send`)
//!
//! # Callees (downstream)
//! - `crate::transfer` (`base64_decode`, `base64_encode`, `sniff_image_mime_type`, `infer_mime_type`, `path_to_file_uri`)
//! - `crate::config::HostPolicy` (`format_quote_block`)

use crate::acp::ContentBlock;
use crate::config::HostPolicy;
use crate::hub::{ComposerAttachmentKind, PromptAttachmentInput};

/// Converts Hub Protocol v1 `ComposerAttachment` payloads on `prompt.send` into ACP
/// [`ContentBlock`] items when the sender (such as `polyglot-web`) does not pre-build `blocks`.
pub(in crate::runtime) fn build_blocks_from_attachments(
    prompt: &str,
    attachments: &[PromptAttachmentInput],
    max_inline_image_bytes: u64,
    policy: &HostPolicy,
) -> Vec<ContentBlock> {
    let mut blocks = Vec::new();
    let mut context_notes = Vec::new();

    for att in attachments {
        match att.kind {
            ComposerAttachmentKind::Image => {
                if let Some(raw_b64) = att
                    .bytes_base64
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let (parsed_mime, data) = if let Some(rest) = raw_b64.strip_prefix("data:") {
                        if let Some((header, payload)) = rest.split_once(',') {
                            let mime = header
                                .split(';')
                                .next()
                                .map(str::trim)
                                .filter(|m| !m.is_empty())
                                .map(str::to_string);
                            (mime, payload.trim().to_string())
                        } else {
                            (None, raw_b64.to_string())
                        }
                    } else {
                        (None, raw_b64.to_string())
                    };
                    if !data.is_empty() {
                        let sniffed_mime = {
                            let clean_prefix: String = data
                                .chars()
                                .filter(|c| !c.is_ascii_whitespace())
                                .take(24)
                                .collect();
                            let aligned_len = (clean_prefix.len() / 4) * 4;
                            if aligned_len >= 4 {
                                crate::transfer::base64_decode(&clean_prefix[..aligned_len])
                                    .ok()
                                    .and_then(|bytes| {
                                        crate::transfer::sniff_image_mime_type(&bytes)
                                    })
                                    .map(str::to_string)
                            } else {
                                None
                            }
                        };
                        let mime_type = sniffed_mime
                            .or_else(|| {
                                att.mime_type
                                    .as_deref()
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .map(str::to_string)
                            })
                            .or(parsed_mime)
                            .unwrap_or_else(|| "image/png".to_string());
                        blocks.push(ContentBlock::Image {
                            data,
                            mime_type,
                            uri: None,
                        });
                        continue;
                    }
                }
                if let Some(raw_path) = att
                    .path
                    .as_deref()
                    .or(att.relative_path.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let path = std::path::Path::new(raw_path);
                    let mime_type = att
                        .mime_type
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .unwrap_or_else(|| crate::transfer::infer_mime_type(raw_path).to_string());
                    let file_uri = crate::transfer::path_to_file_uri(raw_path);
                    if let Ok(meta) = std::fs::metadata(path) {
                        if meta.is_file() && meta.len() <= max_inline_image_bytes {
                            if let Ok(bytes) = std::fs::read(path) {
                                let resolved_mime = crate::transfer::sniff_image_mime_type(&bytes)
                                    .map(str::to_string)
                                    .unwrap_or(mime_type);
                                blocks.push(ContentBlock::Image {
                                    data: crate::transfer::base64_encode(&bytes),
                                    mime_type: resolved_mime,
                                    uri: Some(file_uri),
                                });
                                continue;
                            }
                        }
                    }
                    blocks.push(ContentBlock::ResourceLink {
                        uri: file_uri,
                        name: att.display_name.clone(),
                        title: None,
                        description: Some("Staged image attachment".to_string()),
                        mime_type: Some(mime_type),
                        size: att.byte_size,
                    });
                    continue;
                }
                context_notes.push(format!("[Attached image: {}]", att.display_name));
            }
            ComposerAttachmentKind::File | ComposerAttachmentKind::Folder => {
                if let Some(raw_path) = att
                    .path
                    .as_deref()
                    .or(att.relative_path.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let uri = crate::transfer::path_to_file_uri(raw_path);
                    let name = att
                        .relative_path
                        .as_deref()
                        .unwrap_or(&att.display_name)
                        .to_string();
                    blocks.push(ContentBlock::ResourceLink {
                        uri,
                        name,
                        title: None,
                        description: if att.kind == ComposerAttachmentKind::Folder {
                            Some("Workspace folder reference".to_string())
                        } else {
                            None
                        },
                        mime_type: att.mime_type.clone(),
                        size: att.byte_size,
                    });
                }
            }
            ComposerAttachmentKind::Quote => {
                if let Some(quoted) = att
                    .quoted_text
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let mut attrs = Vec::new();
                    if let Some(sid) = att.source_session_id.as_deref().filter(|s| !s.is_empty()) {
                        attrs.push(format!("session_id=\"{sid}\""));
                    }
                    if let Some(eid) = att.source_entry_id.as_deref().filter(|s| !s.is_empty()) {
                        attrs.push(format!("entry_id=\"{eid}\""));
                    }
                    if att.source_entry_ids.len() > 1 {
                        attrs.push(format!("entry_ids=\"{}\"", att.source_entry_ids.join(",")));
                    }
                    match (att.turn_index, att.end_turn_index) {
                        (Some(start), Some(end)) if start > 0 && end > start => {
                            attrs.push(format!("turns=\"{start}-{end}\""));
                        }
                        (Some(turn), _) if turn > 0 => {
                            attrs.push(format!("turn=\"{turn}\""));
                        }
                        _ => {}
                    }
                    if let Some(agent) = att.agent_id.as_deref().filter(|s| !s.is_empty()) {
                        attrs.push(format!("agent=\"{agent}\""));
                    }
                    let mut block = policy.format_quote_block(&attrs, quoted);
                    if let Some(comment) = att
                        .comment
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        block.push_str(&format!("\nComment: {comment}"));
                    }
                    context_notes.push(block);
                }
            }
            ComposerAttachmentKind::Session => {
                if let Some(sid) = att.source_session_id.as_deref().filter(|s| !s.is_empty()) {
                    context_notes.push(format!(
                        "[Referenced Session: {} (id={sid})]",
                        att.display_name
                    ));
                } else {
                    context_notes.push(format!("[Referenced Session: {}]", att.display_name));
                }
            }
        }
    }

    let trimmed_prompt = prompt.trim();
    let final_text = if context_notes.is_empty() {
        trimmed_prompt.to_string()
    } else if trimmed_prompt.is_empty() {
        context_notes.join("\n\n")
    } else {
        format!("{}\n\n{trimmed_prompt}", context_notes.join("\n\n"))
    };

    if !final_text.is_empty() || blocks.is_empty() {
        blocks.insert(0, ContentBlock::Text { text: final_text });
    }
    blocks
}
