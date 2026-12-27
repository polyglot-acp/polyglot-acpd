//! Deterministic documentation gate for Hub Protocol v1 wire structs (`crates/acpd-core/src/protocol/`).
//!
//! Enforces the permanent `AGENTS.md` rule that every non-obvious public field on wire protocol
//! structs carries a brief Subject-Verb-Object (SVO) `///` doc comment stating who writes it,
//! when it changes, and who treats it as read-only.

use std::fs;
use std::path::Path;

/// Self-evident wire field names exempt from mandatory field-level doc comments.
const SELF_EVIDENT_FIELD_ALLOWLIST: &[&str] = &[
    "id",
    "name",
    "kind",
    "type",
    "status",
    "text",
    "error",
    "ok",
    "title",
    "version",
    "seq",
    "node_id",
    "session_id",
    "agent_id",
    "project_id",
];

#[derive(Debug, PartialEq, Eq)]
struct MissingFieldDoc {
    file: String,
    line: usize,
    struct_name: String,
    field_name: String,
}

fn find_missing_protocol_field_docs(file_label: &str, source: &str) -> Vec<MissingFieldDoc> {
    let mut violations = Vec::new();
    let mut current_struct: Option<String> = None;
    let mut brace_depth: usize = 0;
    let mut pending_doc = false;

    for (idx, raw_line) in source.lines().enumerate() {
        let line_no = idx + 1;
        let trimmed = raw_line.trim();

        // Stop scanning once inline unit tests begin.
        if current_struct.is_none() && trimmed.starts_with("#[cfg(test)]") {
            break;
        }

        if current_struct.is_none() {
            if let Some(rest) = trimmed.strip_prefix("pub struct ") {
                if trimmed.ends_with('{') {
                    let struct_name = rest
                        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                        .next()
                        .unwrap_or("")
                        .to_string();
                    if !struct_name.is_empty() {
                        current_struct = Some(struct_name);
                        brace_depth = 1;
                        pending_doc = false;
                    }
                }
            }
            continue;
        }

        // Track nested braces defensively while inside a `pub struct { ... }` block.
        let opens = trimmed.chars().filter(|&c| c == '{').count();
        let closes = trimmed.chars().filter(|&c| c == '}').count();

        if brace_depth == 1 {
            if let Some(doc_body) = trimmed.strip_prefix("///") {
                if !doc_body.trim().is_empty() {
                    pending_doc = true;
                }
            } else if trimmed.is_empty()
                || trimmed.starts_with("#[")
                || trimmed.starts_with("//")
                || trimmed.starts_with(')')
                || trimmed.starts_with('"')
            {
                // Keep `pending_doc` across attributes or multi-line attribute arguments.
            } else if let Some(rest) = trimmed.strip_prefix("pub ") {
                if let Some(colon_pos) = rest.find(':') {
                    let candidate = rest[..colon_pos].trim();
                    let is_ident = !candidate.is_empty()
                        && candidate
                            .chars()
                            .all(|c| c.is_ascii_alphanumeric() || c == '_');
                    if is_ident {
                        if !SELF_EVIDENT_FIELD_ALLOWLIST.contains(&candidate) && !pending_doc {
                            violations.push(MissingFieldDoc {
                                file: file_label.to_string(),
                                line: line_no,
                                struct_name: current_struct.clone().unwrap_or_default(),
                                field_name: candidate.to_string(),
                            });
                        }
                        pending_doc = false;
                    }
                }
            } else {
                pending_doc = false;
            }
        }

        brace_depth = brace_depth.saturating_add(opens).saturating_sub(closes);
        if brace_depth == 0 {
            current_struct = None;
            pending_doc = false;
        }
    }

    violations
}

#[test]
fn protocol_wire_structs_document_all_non_obvious_public_fields() {
    let protocol_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/protocol");
    let mut entries: Vec<_> = fs::read_dir(&protocol_dir)
        .expect("read src/protocol directory")
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|ext| ext.to_str()) == Some("rs"))
        .collect();
    entries.sort();
    assert!(
        !entries.is_empty(),
        "expected protocol source files in {}",
        protocol_dir.display()
    );

    let mut violations = Vec::new();
    for path in entries {
        let file_label = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("<unknown>");
        let source = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        violations.extend(find_missing_protocol_field_docs(file_label, &source));
    }

    assert!(
        violations.is_empty(),
        "Undocumented non-obvious wire protocol fields detected (add a brief SVO `///` doc comment):\n{}",
        violations
            .iter()
            .map(|v| format!(
                "  - src/protocol/{}:{}: {}.{}",
                v.file, v.line, v.struct_name, v.field_name
            ))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn doc_gate_scanner_detects_missing_docs_and_respects_allowlist() {
    let synthetic = r#"
pub struct SampleWire {
    pub id: String,
    pub session_id: String,
    /// Host sets this timestamp on hydrate; engine echoes it verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(default)]
    pub undocumented_flag: bool,
    ///
    pub empty_doc_field: u64,
}
"#;
    let found = find_missing_protocol_field_docs("synthetic.rs", synthetic);
    assert_eq!(
        found,
        vec![
            MissingFieldDoc {
                file: "synthetic.rs".to_string(),
                line: 9,
                struct_name: "SampleWire".to_string(),
                field_name: "undocumented_flag".to_string(),
            },
            MissingFieldDoc {
                file: "synthetic.rs".to_string(),
                line: 11,
                struct_name: "SampleWire".to_string(),
                field_name: "empty_doc_field".to_string(),
            },
        ]
    );
}
