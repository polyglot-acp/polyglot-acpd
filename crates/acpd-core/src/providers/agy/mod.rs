//! Antigravity (`agy acp`) provider quirk adapter (`ADR 0003 §1`, `PLG-25`).
//!
//! - **Upstream callers:** `crate::providers` facade, `crate::engine::connection` notification
//!   normalizer, and `crate::engine::branch` permission guards.
//! - **Downstream callees:** `crate::providers::acp::wire`, `serde_json::Value`, `uuid::Uuid`.

use std::collections::{HashMap, HashSet};

use serde_json::Value;
use uuid::Uuid;

use crate::providers::acp::wire::{ContentBlock, ParsedSessionUpdate, ToolCallContent};

/// Antigravity accepts HTTP MCP servers in `session/new` even when `initialize` omits the
/// explicit `mcpCapabilities.http` boolean (`spec/providers/antigravity.yaml`).
pub const FORCE_HTTP_MCP: bool = true;

/// Extracts tool name candidates from ACP `toolCall.rawInput`, handling Antigravity's PascalCase
/// `rawInput.ToolName` quirk alongside standard `toolName` / `name` keys (`ADR 0003`, `polyglot-acpd#10`).
pub fn extract_raw_input_tool_names(raw_input: &Value) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(obj) = raw_input.as_object() {
        for (k, v) in obj {
            if matches!(k.to_ascii_lowercase().as_str(), "toolname" | "name") {
                if let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    out.push(s.to_string());
                }
            }
        }
    }
    out
}

/// Extracts the child subagent conversation UUID from Antigravity's flat-stream `toolCallId`
/// encoding (`<uuid>:<call_id>`, empirically verified on `agy acp` v1.6.7, `PLG-25`).
///
/// Parent tool calls emit plain `call_<digits>` IDs without a UUID prefix and return `None`.
pub fn extract_subagent_id_from_tool_call_id(tool_call_id: &str) -> Option<&str> {
    let (prefix, suffix) = tool_call_id.split_once(':')?;
    if suffix.trim().is_empty() {
        return None;
    }
    // Require canonical hyphenated UUIDv* prefix (36 chars) so arbitrary colon-delimited
    // MCP or shell IDs are never misclassified as Antigravity subagents.
    if prefix.len() == 36 && Uuid::parse_str(prefix).is_ok() {
        Some(prefix)
    } else {
        None
    }
}

/// Normalizes an Antigravity flat-stream `ParsedSessionUpdate` (`PLG-25`) into the canonical
/// `acpd-core` subagent attribution representation used by standard ACP Subagent Sessions
/// (`PLG-24`).
///
/// Keeps Antigravity's `<uuid>:call_...` wire quirk strictly inside `providers/agy` so
/// downstream `state/`, `semantic`, and Hub Protocol v1 clients stay completely provider-agnostic.
pub fn normalize_flat_subagent_update(update: &mut ParsedSessionUpdate) {
    match update {
        ParsedSessionUpdate::ToolCall {
            tool_call_id,
            is_background_meta,
            subagent_id,
            ..
        }
        | ParsedSessionUpdate::ToolCallUpdate {
            tool_call_id,
            is_background_meta,
            subagent_id,
            ..
        } if subagent_id.is_none() => {
            if let Some(sub_id) = extract_subagent_id_from_tool_call_id(tool_call_id) {
                *subagent_id = Some(sub_id.to_string());
                *is_background_meta = true;
            }
        }
        _ => {}
    }
}

/// Metadata attributed to an Antigravity flat-stream subagent from its parent `invoke_subagent`
/// tool call (`PLG-25`).
///
/// Applied strictly as inferred metadata (without marking the subagent explicit) so AGY
/// subagents still settle cleanly on parent turn completion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgySubagentMetadata {
    /// Child subagent conversation UUID extracted from `<uuid>:call_...` or `conversationId`.
    pub subagent_id: String,
    /// Human-readable role or agent type label from `invoke_subagent` `rawInput`.
    pub title: Option<String>,
    /// Concise task/type subtitle derived from `invoke_subagent` `rawInput`.
    pub description: Option<String>,
    /// Parent mainline `invoke_subagent` tool call ID that spawned this subagent.
    pub parent_tool_call_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingAgySubagentSpawn {
    parent_tool_call_id: String,
    title: Option<String>,
    description: Option<String>,
}

/// Connection-scoped correlator that pairs parent `invoke_subagent` tool calls (`rawInput.Role`,
/// `rawInput.TypeName`, `rawInput.Prompt`) with Antigravity's flat-stream `<uuid>:call_...`
/// child updates (`PLG-25`).
///
/// `agy acp` v1.6.7 omits `rawOutput`/`conversationId` on parent `invoke_subagent` updates,
/// so correlation follows two strict, zero-misattribution rules:
/// 1. If `rawOutput` or `content` carries an explicit `conversationId` UUID, bind 1:1 immediately
///    (works even under concurrent parallel launches and retroactively after child tools arrive).
/// 2. Otherwise, bind only when exactly one unbound `invoke_subagent` launch is pending and no
///    unresolved ambiguous parallel child is in flight. When multiple parallel launches are
///    simultaneously unbound without an explicit UUID, leave them unguessed rather than swapping
///    roles, and drain the ambiguous batch once the matching count of distinct child UUIDs has
///    appeared. Consumed parent `toolCallId`s are remembered so subsequent `tool_call_update`
///    frames never re-enqueue them.
#[derive(Debug, Default)]
pub struct AgySubagentCorrelator {
    pending_spawns: Vec<PendingAgySubagentSpawn>,
    known_spawns: HashMap<String, (Option<String>, Option<String>)>,
    consumed_parent_ids: HashSet<String>,
    seen_subagents: HashSet<String>,
    ambiguous_child_ids: HashSet<String>,
}

impl AgySubagentCorrelator {
    /// Creates an empty connection-scoped correlator.
    pub fn new() -> Self {
        Self::default()
    }

    /// Seeds already-tracked subagent IDs (e.g. after a connection reconnect) so late tool calls
    /// from pre-reconnect subagents never consume a newly pending `invoke_subagent` launch.
    pub fn seed_known_subagents<'a>(&mut self, ids: impl IntoIterator<Item = &'a str>) {
        for id in ids {
            let trimmed = id.trim();
            if !trimmed.is_empty() {
                self.seen_subagents.insert(trimmed.to_string());
            }
        }
    }

    /// Clears stale unbound `invoke_subagent` launches once no inferred subagents remain running
    /// across a new prompt turn (for example, a prior subagent that replied without calling tools).
    pub fn clear_pending(&mut self) {
        for spawn in self.pending_spawns.drain(..) {
            self.consumed_parent_ids.insert(spawn.parent_tool_call_id);
        }
        self.ambiguous_child_ids.clear();
    }

    /// Observes an already flat-normalized `ParsedSessionUpdate` and returns attributed metadata
    /// when a parent `invoke_subagent` call can be unambiguously paired with a child UUID.
    pub fn correlate_update(
        &mut self,
        update: &ParsedSessionUpdate,
    ) -> Option<AgySubagentMetadata> {
        match update {
            ParsedSessionUpdate::ToolCall {
                tool_call_id,
                title,
                content,
                raw_input,
                raw_output,
                subagent_id,
                ..
            } => self.correlate_tool_event(
                tool_call_id,
                Some(title.as_str()),
                Some(content.as_slice()),
                raw_input.as_ref(),
                raw_output.as_ref(),
                subagent_id.as_deref(),
            ),
            ParsedSessionUpdate::ToolCallUpdate {
                tool_call_id,
                title,
                content,
                raw_input,
                raw_output,
                subagent_id,
                ..
            } => self.correlate_tool_event(
                tool_call_id,
                title.as_deref(),
                content.as_deref(),
                raw_input.as_ref(),
                raw_output.as_ref(),
                subagent_id.as_deref(),
            ),
            _ => None,
        }
    }

    fn drain_ambiguous_batch_if_satisfied(&mut self) {
        if !self.pending_spawns.is_empty()
            && self.ambiguous_child_ids.len() >= self.pending_spawns.len()
        {
            for spawn in self.pending_spawns.drain(..) {
                self.consumed_parent_ids.insert(spawn.parent_tool_call_id);
            }
            self.ambiguous_child_ids.clear();
        }
    }

    fn correlate_tool_event(
        &mut self,
        tool_call_id: &str,
        title: Option<&str>,
        content: Option<&[ToolCallContent]>,
        raw_input: Option<&Value>,
        raw_output: Option<&Value>,
        subagent_id: Option<&str>,
    ) -> Option<AgySubagentMetadata> {
        if let Some(sub_id) = subagent_id {
            if !self.seen_subagents.insert(sub_id.to_string()) {
                return None;
            }
            if self.pending_spawns.len() == 1 && self.ambiguous_child_ids.is_empty() {
                let spawn = self.pending_spawns.remove(0);
                self.consumed_parent_ids
                    .insert(spawn.parent_tool_call_id.clone());
                return Some(AgySubagentMetadata {
                    subagent_id: sub_id.to_string(),
                    title: spawn.title,
                    description: spawn.description,
                    parent_tool_call_id: Some(spawn.parent_tool_call_id),
                });
            }
            if !self.pending_spawns.is_empty() {
                self.ambiguous_child_ids.insert(sub_id.to_string());
                self.drain_ambiguous_batch_if_satisfied();
            }
            return None;
        }

        let is_known_spawn = self.known_spawns.contains_key(tool_call_id);
        let is_spawn_call = is_known_spawn || is_agy_invoke_subagent_call(title);
        if !is_spawn_call {
            return None;
        }

        let (derived_title, derived_desc) = raw_input
            .map(extract_invoke_subagent_labels)
            .unwrap_or((None, None));
        let (merged_title, merged_desc) = {
            let entry = self
                .known_spawns
                .entry(tool_call_id.to_string())
                .or_insert((None, None));
            if derived_title.is_some() {
                entry.0 = derived_title;
            }
            if derived_desc.is_some() {
                entry.1 = derived_desc;
            }
            entry.clone()
        };

        if let Some(exact_sub_id) = extract_explicit_conversation_id(raw_output, content) {
            self.pending_spawns
                .retain(|p| p.parent_tool_call_id != tool_call_id);
            self.consumed_parent_ids.insert(tool_call_id.to_string());
            self.seen_subagents.insert(exact_sub_id.clone());
            self.ambiguous_child_ids.remove(&exact_sub_id);
            if self.pending_spawns.is_empty() {
                self.ambiguous_child_ids.clear();
            } else {
                self.drain_ambiguous_batch_if_satisfied();
            }
            return Some(AgySubagentMetadata {
                subagent_id: exact_sub_id,
                title: merged_title,
                description: merged_desc,
                parent_tool_call_id: Some(tool_call_id.to_string()),
            });
        }

        if self.consumed_parent_ids.contains(tool_call_id) {
            return None;
        }

        if let Some(existing) = self
            .pending_spawns
            .iter_mut()
            .find(|p| p.parent_tool_call_id == tool_call_id)
        {
            if merged_title.is_some() {
                existing.title = merged_title;
            }
            if merged_desc.is_some() {
                existing.description = merged_desc;
            }
        } else {
            // Always enqueue every newly observed `invoke_subagent` call even when its initial
            // frame omits `rawInput`, so parallel launch counting (`len >= 2`) stays exact.
            self.pending_spawns.push(PendingAgySubagentSpawn {
                parent_tool_call_id: tool_call_id.to_string(),
                title: merged_title,
                description: merged_desc,
            });
        }
        None
    }
}

fn is_agy_invoke_subagent_call(title: Option<&str>) -> bool {
    let Some(t) = title.map(str::trim) else {
        return false;
    };
    t.eq_ignore_ascii_case("Run invoke_subagent") || t.eq_ignore_ascii_case("invoke_subagent")
}

fn extract_invoke_subagent_labels(raw_input: &Value) -> (Option<String>, Option<String>) {
    let Some(obj) = raw_input.as_object() else {
        return (None, None);
    };
    let role = obj
        .get("Role")
        .or_else(|| obj.get("role"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let type_name = obj
        .get("TypeName")
        .or_else(|| obj.get("typeName"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let prompt_first_line = obj
        .get("Prompt")
        .or_else(|| obj.get("prompt"))
        .and_then(Value::as_str)
        .and_then(|s| s.lines().map(str::trim).find(|line| !line.is_empty()));

    let title = role.or(type_name).map(ToString::to_string);
    let description = if let Some(role_str) = role {
        let distinct_type = type_name.filter(|tn| !tn.eq_ignore_ascii_case(role_str));
        match (distinct_type, prompt_first_line) {
            (Some(tn), Some(p)) => Some(format!("{tn} · {p}")),
            (Some(tn), None) => Some(tn.to_string()),
            (None, Some(p)) => Some(p.to_string()),
            (None, None) => None,
        }
    } else {
        prompt_first_line.map(ToString::to_string)
    };
    (title, description)
}

fn extract_explicit_conversation_id(
    raw_output: Option<&Value>,
    content: Option<&[ToolCallContent]>,
) -> Option<String> {
    if let Some(val) = raw_output {
        if let Some(id) = extract_conversation_id_from_value(val) {
            return Some(id);
        }
    }
    if let Some(items) = content {
        for item in items {
            match item {
                ToolCallContent::Session { session_id } => {
                    let trimmed = session_id.trim();
                    if is_uuid(trimmed) {
                        return Some(trimmed.to_string());
                    }
                }
                ToolCallContent::Content {
                    content: ContentBlock::Text { text },
                } => {
                    if let Some(id) = extract_conversation_id_from_str(text) {
                        return Some(id);
                    }
                }
                _ => {}
            }
        }
    }
    None
}

fn extract_conversation_id_from_value(val: &Value) -> Option<String> {
    if let Some(obj) = val.as_object() {
        for key in [
            "conversationId",
            "conversation_id",
            "sessionId",
            "session_id",
        ] {
            if let Some(s) = obj.get(key).and_then(Value::as_str).map(str::trim) {
                if is_uuid(s) {
                    return Some(s.to_string());
                }
            }
        }
        return None;
    }
    val.as_str().and_then(extract_conversation_id_from_str)
}

fn extract_conversation_id_from_str(text: &str) -> Option<String> {
    let start = text.find('{')?;
    let end = text.rfind('}')?;
    if end <= start {
        return None;
    }
    let parsed: Value = serde_json::from_str(&text[start..=end]).ok()?;
    extract_conversation_id_from_value(&parsed)
}

fn is_uuid(s: &str) -> bool {
    s.len() == 36 && Uuid::parse_str(s).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::providers::acp::wire::{parse_session_update, ToolCallStatus};

    #[test]
    fn extracts_uuid_prefix_from_agy_subagent_tool_call_id() {
        assert_eq!(
            extract_subagent_id_from_tool_call_id(
                "2b7b9664-cf50-4ec7-8a3b-0a9db694062c:call_418267431584311642"
            ),
            Some("2b7b9664-cf50-4ec7-8a3b-0a9db694062c")
        );
        assert_eq!(
            extract_subagent_id_from_tool_call_id("call_16900308472057140956"),
            None
        );
        assert_eq!(
            extract_subagent_id_from_tool_call_id("mcp_server:tool_name"),
            None
        );
        assert_eq!(
            extract_subagent_id_from_tool_call_id("2b7b9664-cf50-4ec7-8a3b-0a9db694062c:"),
            None
        );
    }

    #[test]
    fn normalizes_agy_flat_tool_call_into_subagent_attribution() {
        let mut upd = ParsedSessionUpdate::ToolCall {
            tool_call_id: "4fe9b5d1-123e-4d54-b6f2-df6b3d67e931:call_10627175847023531462"
                .to_string(),
            title: "File /workspace/AGENTS.md".to_string(),
            kind: Some("read".to_string()),
            status: ToolCallStatus::InProgress,
            locations: Vec::new(),
            content: Vec::new(),
            raw_input: None,
            raw_output: None,
            is_background_meta: false,
            subagent_id: None,
        };
        normalize_flat_subagent_update(&mut upd);
        match upd {
            ParsedSessionUpdate::ToolCall {
                is_background_meta,
                subagent_id,
                ..
            } => {
                assert!(is_background_meta);
                assert_eq!(
                    subagent_id.as_deref(),
                    Some("4fe9b5d1-123e-4d54-b6f2-df6b3d67e931")
                );
            }
            other => panic!("unexpected variant {other:?}"),
        }
    }

    #[test]
    fn correlates_captured_agy_invoke_subagent_without_raw_output() {
        let mut corr = AgySubagentCorrelator::new();

        // Real `agy acp` v1.6.7 emits both `tool_call` (in_progress) and `tool_call_update`
        // (completed) with identical `toolCallId` and `rawInput`, and omits `rawOutput`.
        let mut tc = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_3104387456452406474",
            "name": "invoke_subagent",
            "status": "in_progress",
            "kind": "other",
            "title": "Run invoke_subagent",
            "rawInput": {
                "Role": "PLG-23 Client Auditor",
                "TypeName": "research",
                "Prompt": "Audit subagent contract and UI\nSecond line omitted"
            }
        }));
        normalize_flat_subagent_update(&mut tc);
        assert_eq!(corr.correlate_update(&tc), None);

        let mut tcu = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call_3104387456452406474",
            "name": "invoke_subagent",
            "status": "completed",
            "kind": "other",
            "title": "Run invoke_subagent",
            "rawInput": {
                "Role": "PLG-23 Client Auditor",
                "TypeName": "research",
                "Prompt": "Audit subagent contract and UI\nSecond line omitted"
            }
        }));
        normalize_flat_subagent_update(&mut tcu);
        assert_eq!(corr.correlate_update(&tcu), None);

        // First child tool call binds unambiguously.
        let mut child1 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "449a4fe6-841f-4972-971b-66ec155dee50:call_16700186314404578944",
            "title": "git log -n 15 --oneline",
            "kind": "execute",
            "status": "in_progress"
        }));
        normalize_flat_subagent_update(&mut child1);
        assert_eq!(
            corr.correlate_update(&child1),
            Some(AgySubagentMetadata {
                subagent_id: "449a4fe6-841f-4972-971b-66ec155dee50".to_string(),
                title: Some("PLG-23 Client Auditor".to_string()),
                description: Some("research · Audit subagent contract and UI".to_string()),
                parent_tool_call_id: Some("call_3104387456452406474".to_string()),
            })
        );

        // Subsequent tool calls from the same subagent do not re-emit metadata.
        let mut child2 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "449a4fe6-841f-4972-971b-66ec155dee50:call_4587540567870577415",
            "title": "git show --stat",
            "kind": "execute",
            "status": "completed"
        }));
        normalize_flat_subagent_update(&mut child2);
        assert_eq!(corr.correlate_update(&child2), None);
    }

    #[test]
    fn parallel_unbound_spawns_never_misattribute_and_drain_for_next_single_spawn() {
        let mut corr = AgySubagentCorrelator::new();

        for (cid, role) in [
            ("call_p1", "Backend Auditor"),
            ("call_p2", "Frontend Auditor"),
        ] {
            let mut tc = parse_session_update(&serde_json::json!({
                "sessionUpdate": "tool_call",
                "toolCallId": cid,
                "title": "Run invoke_subagent",
                "status": "in_progress",
                "rawInput": { "Role": role, "TypeName": "research", "Prompt": "Inspect" }
            }));
            normalize_flat_subagent_update(&mut tc);
            assert_eq!(corr.correlate_update(&tc), None);
        }

        // Neither parallel child is mislabeled with the other's role.
        for child_uuid in [
            "11111111-1111-4111-8111-111111111111",
            "22222222-2222-4222-8222-222222222222",
        ] {
            let mut child = parse_session_update(&serde_json::json!({
                "sessionUpdate": "tool_call",
                "toolCallId": format!("{child_uuid}:call_1"),
                "title": "Read file",
                "status": "in_progress"
            }));
            normalize_flat_subagent_update(&mut child);
            assert_eq!(corr.correlate_update(&child), None);
        }

        // Ambiguous batch has drained; a subsequent single spawn binds cleanly.
        let mut tc3 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_p3",
            "title": "Run invoke_subagent",
            "status": "completed",
            "rawInput": { "Role": "Release Verifier", "TypeName": "research" }
        }));
        normalize_flat_subagent_update(&mut tc3);
        assert_eq!(corr.correlate_update(&tc3), None);

        let mut child3 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "33333333-3333-4333-8333-333333333333:call_1",
            "title": "cargo test",
            "status": "in_progress"
        }));
        normalize_flat_subagent_update(&mut child3);
        assert_eq!(
            corr.correlate_update(&child3),
            Some(AgySubagentMetadata {
                subagent_id: "33333333-3333-4333-8333-333333333333".to_string(),
                title: Some("Release Verifier".to_string()),
                description: Some("research".to_string()),
                parent_tool_call_id: Some("call_p3".to_string()),
            })
        );
    }

    #[test]
    fn explicit_conversation_id_in_raw_output_binds_even_under_parallel_spawns() {
        let mut corr = AgySubagentCorrelator::new();

        let mut tc_a = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_a",
            "title": "Run invoke_subagent",
            "status": "in_progress",
            "rawInput": { "Role": "Alpha", "TypeName": "research" }
        }));
        normalize_flat_subagent_update(&mut tc_a);
        assert_eq!(corr.correlate_update(&tc_a), None);

        let mut tc_b = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_b",
            "title": "Run invoke_subagent",
            "status": "in_progress",
            "rawInput": { "Role": "Beta", "TypeName": "research" }
        }));
        normalize_flat_subagent_update(&mut tc_b);
        assert_eq!(corr.correlate_update(&tc_b), None);

        let mut tcu_b = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call_b",
            "status": "completed",
            "rawOutput": "Created the following subagent:\n{\"conversationId\": \"bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb\"}"
        }));
        normalize_flat_subagent_update(&mut tcu_b);
        assert_eq!(
            corr.correlate_update(&tcu_b),
            Some(AgySubagentMetadata {
                subagent_id: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb".to_string(),
                title: Some("Beta".to_string()),
                description: Some("research".to_string()),
                parent_tool_call_id: Some("call_b".to_string()),
            })
        );

        // Only Alpha remains pending, so Alpha's child also binds cleanly.
        let mut child_a = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa:call_1",
            "title": "Read file",
            "status": "in_progress"
        }));
        normalize_flat_subagent_update(&mut child_a);
        assert_eq!(
            corr.correlate_update(&child_a),
            Some(AgySubagentMetadata {
                subagent_id: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa".to_string(),
                title: Some("Alpha".to_string()),
                description: Some("research".to_string()),
                parent_tool_call_id: Some("call_a".to_string()),
            })
        );
    }

    #[test]
    fn late_parent_completion_after_child_bind_never_reenqueues_or_misattributes() {
        let mut corr = AgySubagentCorrelator::new();

        // 1. Parent tool_call(in_progress) arrives, child binds BEFORE parent completes.
        let mut tc1 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_1",
            "title": "Run invoke_subagent",
            "status": "in_progress",
            "rawInput": { "Role": "First Auditor", "TypeName": "research" }
        }));
        normalize_flat_subagent_update(&mut tc1);
        assert_eq!(corr.correlate_update(&tc1), None);

        let mut child1 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "11111111-1111-4111-8111-111111111111:call_1",
            "title": "Read file",
            "status": "in_progress"
        }));
        normalize_flat_subagent_update(&mut child1);
        assert_eq!(
            corr.correlate_update(&child1).and_then(|m| m.title),
            Some("First Auditor".to_string())
        );

        // 2. Late ToolCallUpdate(completed) for call_1 must NOT re-enqueue call_1.
        let mut tcu1 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call_1",
            "title": "Run invoke_subagent",
            "status": "completed",
            "rawInput": { "Role": "First Auditor", "TypeName": "research" }
        }));
        normalize_flat_subagent_update(&mut tcu1);
        assert_eq!(corr.correlate_update(&tcu1), None);

        // 3. Next sequential spawn call_2 still binds cleanly (no ghost len==2 ambiguity).
        let mut tc2 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_2",
            "title": "Run invoke_subagent",
            "status": "in_progress",
            "rawInput": { "Role": "Second Auditor", "TypeName": "research" }
        }));
        normalize_flat_subagent_update(&mut tc2);
        assert_eq!(corr.correlate_update(&tc2), None);

        let mut child2 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "22222222-2222-4222-8222-222222222222:call_1",
            "title": "Read file",
            "status": "in_progress"
        }));
        normalize_flat_subagent_update(&mut child2);
        assert_eq!(
            corr.correlate_update(&child2),
            Some(AgySubagentMetadata {
                subagent_id: "22222222-2222-4222-8222-222222222222".to_string(),
                title: Some("Second Auditor".to_string()),
                description: Some("research".to_string()),
                parent_tool_call_id: Some("call_2".to_string()),
            })
        );
    }

    #[test]
    fn unlabeled_parallel_spawn_blocks_misattribution_and_late_explicit_id_retains_labels() {
        let mut corr = AgySubagentCorrelator::new();

        // Spawn 1 has labels; parallel Spawn 2 arrives without rawInput yet.
        let mut tc1 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_labeled",
            "title": "Run invoke_subagent",
            "status": "in_progress",
            "rawInput": { "Role": "Backend Auditor", "TypeName": "research" }
        }));
        normalize_flat_subagent_update(&mut tc1);
        assert_eq!(corr.correlate_update(&tc1), None);

        let mut tc2 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_unlabeled",
            "title": "Run invoke_subagent",
            "status": "in_progress"
        }));
        normalize_flat_subagent_update(&mut tc2);
        assert_eq!(corr.correlate_update(&tc2), None);

        // Both children arrive -> neither is misattributed, batch drains.
        for uid in [
            "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
            "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb",
        ] {
            let mut c = parse_session_update(&serde_json::json!({
                "sessionUpdate": "tool_call",
                "toolCallId": format!("{uid}:call_1"),
                "title": "Read file",
                "status": "in_progress"
            }));
            normalize_flat_subagent_update(&mut c);
            assert_eq!(corr.correlate_update(&c), None);
        }

        // Later explicit rawOutput.conversationId without repeated rawInput still recovers labels!
        let mut late_tcu1 = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call_labeled",
            "status": "completed",
            "rawOutput": { "conversationId": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa" }
        }));
        normalize_flat_subagent_update(&mut late_tcu1);
        assert_eq!(
            corr.correlate_update(&late_tcu1),
            Some(AgySubagentMetadata {
                subagent_id: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa".to_string(),
                title: Some("Backend Auditor".to_string()),
                description: Some("research".to_string()),
                parent_tool_call_id: Some("call_labeled".to_string()),
            })
        );
    }

    #[test]
    fn seeded_known_subagents_and_partial_ambiguous_explicit_resolution_prevent_stranding() {
        let mut corr = AgySubagentCorrelator::new();
        corr.seed_known_subagents(["99999999-9999-4999-8999-999999999999"]);

        // Pre-reconnect subagent late tool call never consumes a new pending launch.
        let mut tc_new = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "call_new",
            "title": "Run invoke_subagent",
            "status": "in_progress",
            "rawInput": { "Role": "Fresh Auditor", "TypeName": "research" }
        }));
        normalize_flat_subagent_update(&mut tc_new);
        assert_eq!(corr.correlate_update(&tc_new), None);

        let mut old_child = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "99999999-9999-4999-8999-999999999999:call_late",
            "title": "Late tool",
            "status": "completed"
        }));
        normalize_flat_subagent_update(&mut old_child);
        assert_eq!(corr.correlate_update(&old_child), None);

        let mut new_child = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "88888888-8888-4888-8888-888888888888:call_1",
            "title": "Fresh tool",
            "status": "in_progress"
        }));
        normalize_flat_subagent_update(&mut new_child);
        assert_eq!(
            corr.correlate_update(&new_child).and_then(|m| m.title),
            Some("Fresh Auditor".to_string())
        );

        // Partial ambiguous batch where child A appears before call_b resolves explicitly:
        // call_a must drain cleanly rather than staying stranded at len==1 for an unrelated future child.
        for (cid, role) in [("call_a", "Alpha"), ("call_b", "Beta")] {
            let mut tc = parse_session_update(&serde_json::json!({
                "sessionUpdate": "tool_call",
                "toolCallId": cid,
                "title": "Run invoke_subagent",
                "status": "in_progress",
                "rawInput": { "Role": role, "TypeName": "research" }
            }));
            normalize_flat_subagent_update(&mut tc);
            assert_eq!(corr.correlate_update(&tc), None);
        }
        let mut child_a = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa:call_1",
            "title": "Read file",
            "status": "in_progress"
        }));
        normalize_flat_subagent_update(&mut child_a);
        assert_eq!(corr.correlate_update(&child_a), None);

        let mut tcu_b = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call_b",
            "status": "completed",
            "rawOutput": { "conversationId": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb" }
        }));
        normalize_flat_subagent_update(&mut tcu_b);
        assert_eq!(
            corr.correlate_update(&tcu_b).and_then(|m| m.title),
            Some("Beta".to_string())
        );

        // An unrelated future child UUID without a new spawn must NOT steal call_a.
        let mut unrelated = parse_session_update(&serde_json::json!({
            "sessionUpdate": "tool_call",
            "toolCallId": "cccccccc-cccc-4ccc-8ccc-cccccccccccc:call_1",
            "title": "Unrelated tool",
            "status": "in_progress"
        }));
        normalize_flat_subagent_update(&mut unrelated);
        assert_eq!(corr.correlate_update(&unrelated), None);
    }
}
