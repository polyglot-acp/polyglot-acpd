//! Binary image asset resolution and exact-match base64 deduplication (`ADR 0007 §2.1, §4.6`).

use std::collections::HashMap;

use serde_json::{json, Map, Value};

use crate::acp::{ContentBlock, ToolCallContent};
use crate::hub::TranscriptEntry;
use crate::transfer::sha256_base64_hex_and_size;

/// Binary image metadata and source base64 that the asset resolver extracts from a tool call (`ADR 0007 §4.6`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedEntryAsset {
    /// Deterministic per-entry asset identifier (e.g. `"img-0"`).
    pub asset_id: String,
    /// Sanitized HTTP image MIME type (e.g. `"image/png"`).
    pub mime_type: String,
    /// Raw RFC 4648 base64 string retained in memory for streaming decode.
    pub base64_data: String,
    /// Exact decoded binary byte length computed via streaming decode.
    pub byte_size: u64,
    /// Lowercase 64-hex SHA-256 digest of decoded binary bytes used as HTTP `ETag`.
    pub sha256: String,
}

/// Resolves a binary image asset (`asset_id`, e.g. `"img-0"`) inside a [`TranscriptEntry`]
/// and computes its decoded byte size and SHA-256 ETag in constant `64 KiB` RAM (`ADR 0007 §4.6`).
pub fn resolve_entry_asset(
    entry: &TranscriptEntry,
    asset_id: &str,
) -> Result<ResolvedEntryAsset, crate::hub::CatalogErrorCode> {
    let TranscriptEntry::ToolCall { content, .. } = entry else {
        return Err(crate::hub::CatalogErrorCode::AssetNotFound);
    };
    let mut img_idx = 0usize;
    for block in content {
        if let ToolCallContent::Content {
            content: ContentBlock::Image {
                data, mime_type, ..
            },
        } = block
        {
            let cur_id = format!("img-{img_idx}");
            img_idx += 1;
            if cur_id == asset_id {
                let (sha256, byte_size) = sha256_base64_hex_and_size(data)
                    .map_err(|_| crate::hub::CatalogErrorCode::InvalidPayload)?;
                return Ok(ResolvedEntryAsset {
                    asset_id: cur_id,
                    mime_type: sanitize_http_mime_type(mime_type),
                    base64_data: data.clone(),
                    byte_size,
                    sha256,
                });
            }
        }
    }
    Err(crate::hub::CatalogErrorCode::AssetNotFound)
}

/// Replaces any `Value::String(s)` inside `raw_output` that byte-matches an extracted
/// `ContentBlock::Image.data` with `{"$polyglotAssetRef": "<assetId>"}` (`ADR 0007 §2.1`).
/// Strictly exact byte equality — zero heuristic sniffing.
pub fn dedup_raw_output_exact_images(value: &Value, exact_map: &HashMap<&str, String>) -> Value {
    match value {
        Value::String(s) => {
            if let Some(asset_id) = exact_map.get(s.as_str()) {
                json!({ "$polyglotAssetRef": asset_id })
            } else {
                Value::String(s.clone())
            }
        }
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| dedup_raw_output_exact_images(item, exact_map))
                .collect(),
        ),
        Value::Object(map) => {
            let mut out = Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), dedup_raw_output_exact_images(v, exact_map));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn sanitize_http_mime_type(raw: &str) -> String {
    let trimmed = raw.trim();
    if !trimmed.is_empty()
        && trimmed.len() <= 128
        && !trimmed
            .bytes()
            .any(|b| b < 0x20 || b == 0x7f || b == b'\r' || b == b'\n')
        && trimmed.contains('/')
    {
        trimmed.to_string()
    } else {
        "application/octet-stream".to_string()
    }
}
