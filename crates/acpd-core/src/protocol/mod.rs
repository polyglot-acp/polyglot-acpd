//! Top-contract Polyglot Node/Hub Protocol v1 types (`spec/hub-protocol-v1.schema.json`).

#![deny(missing_docs)]

mod branch;
mod catalog;
mod command;
mod hook;
mod node;
mod session;
mod transcript;

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use self::branch::*;
pub use self::catalog::*;
pub use self::command::*;
pub use self::hook::*;
pub use self::node::*;
pub use self::session::*;
pub use self::transcript::*;

pub(super) fn default_true() -> bool {
    true
}

pub(super) fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

pub(super) fn is_zero_u32(v: &u32) -> bool {
    *v == 0
}

pub(super) fn is_false(v: &bool) -> bool {
    !*v
}

/// Top-level wire envelope for Polyglot Node/Hub Protocol v1.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Envelope<T = Value> {
    /// Sender sets the Hub Protocol schema version (`HUB_PROTOCOL_VERSION`); receivers validate it read-only.
    pub version: u32,
    /// Sender mints a unique message identifier per envelope; responders echo it in `correlation_id`.
    pub id: String,
    /// Sender sets this immutable wire discriminator on creation; receivers dispatch on it read-only.
    #[serde(rename = "type")]
    pub message_type: String,
    /// Sender stamps this UTC RFC 3339 emission time per message; receivers treat it as read-only.
    pub timestamp: String,
    /// Sender or Hub stamps the owning node ID for routing; receivers treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<String>,
    /// Responder copies the originating request `id` to pair replies; callers match on it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    /// Sender serializes the message-specific JSON body here; routers forward it read-only until typed dispatch.
    pub payload: T,
}

impl<T> Envelope<T> {
    /// Creates a protocol v1 envelope with the given type, id, timestamp, and payload.
    pub fn new(
        id: impl Into<String>,
        message_type: impl Into<String>,
        timestamp: impl Into<String>,
        payload: T,
    ) -> Self {
        Self {
            version: crate::HUB_PROTOCOL_VERSION,
            id: id.into(),
            message_type: message_type.into(),
            timestamp: timestamp.into(),
            node_id: None,
            correlation_id: None,
            payload,
        }
    }
}

impl Envelope<Value> {
    /// Creates a protocol v1 envelope by serializing a strongly typed payload struct.
    pub fn from_typed<T: Serialize>(
        id: impl Into<String>,
        message_type: impl Into<String>,
        timestamp: impl Into<String>,
        payload: &T,
    ) -> serde_json::Result<Self> {
        Ok(Self::new(
            id,
            message_type,
            timestamp,
            serde_json::to_value(payload)?,
        ))
    }
}

/// `ack` correlated acknowledgement payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AckPayload {
    /// Engine sets this flag to `true` when the correlated command succeeded; callers treat it as read-only.
    pub ok: bool,
    /// Engine sets a short machine-readable outcome label per command; callers treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Engine attaches the post-command session header when applicable; callers treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionHeader>,
    /// Engine populates command-specific auxiliary fields here; callers read them without mutating engine state.
    #[serde(flatten, default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra: BTreeMap<String, Value>,
}

/// `error` correlated error payload.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorPayload {
    /// Engine sets this stable snake_case error code on command failure; callers branch on it read-only.
    pub code: String,
    /// Engine provides a human-readable failure diagnostic; clients display it read-only.
    pub message: String,
    /// Engine sets this flag when retrying the same request may succeed; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub retryable: bool,
    /// Engine optionally attaches structured error context; clients treat it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

/// `engine.lagged` payload emitted when a local event consumer lags behind the engine broadcast channel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineLaggedEvent {
    /// Engine reports how many broadcast envelopes this consumer missed; consumers resync read-only.
    pub skipped: u64,
}

impl EngineLaggedEvent {
    /// Builds a valid Hub Protocol v1 `engine.lagged` envelope.
    pub fn into_envelope(skipped: u64, node_id: Option<String>) -> Envelope<Self> {
        let mut env = Envelope::new(
            format!("lag_{}", uuid::Uuid::new_v4().simple()),
            "engine.lagged",
            crate::now_rfc3339(),
            Self { skipped },
        );
        env.node_id = node_id;
        env
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips_session_delta_envelope() {
        let delta = SessionDelta {
            session_id: "sess-1".to_string(),
            seq: 42,
            coalesce_window_ms: crate::DEFAULT_DELTA_COALESCE_WINDOW_MS,
            ops: vec![
                TranscriptDeltaOp::EntryAppend {
                    entry: TranscriptEntry::AssistantMessage {
                        id: "entry-1".to_string(),
                        timestamp: "2026-12-11T00:00:00Z".to_string(),
                        text: "Hello ".to_string(),
                        is_streaming: true,
                        message_id: Some("msg-1".to_string()),
                        agent_id: Some("agy".to_string()),
                        model_id: Some("gemini-4-neon".to_string()),
                        model_label: Some("Gemini 4 Neon".to_string()),
                        turn_usage: None,
                        turn_duration_ms: None,
                        branch_id: None,
                        subagent_id: None,
                        detached: false,
                        detached_at_epoch: None,
                        summary_of_branch_id: None,
                        landed_by: None,
                        merge_group_id: None,
                        landed_trace: Vec::new(),
                        turn_meta: None,
                    },
                },
                TranscriptDeltaOp::TextAppend {
                    entry_id: "entry-1".to_string(),
                    field: "text".to_string(),
                    delta: "world!".to_string(),
                    is_streaming: Some(true),
                },
            ],
        };
        let env = Envelope::new("msg-42", "session.delta", "2026-12-11T00:00:00Z", delta);
        let encoded = serde_json::to_string(&env).expect("serialize envelope");
        let decoded: Envelope<SessionDelta> =
            serde_json::from_str(&encoded).expect("deserialize envelope");
        assert_eq!(decoded.version, crate::HUB_PROTOCOL_VERSION);
        assert_eq!(decoded.payload.coalesce_window_ms, 16);
        assert_eq!(decoded.payload.ops.len(), 2);
    }

    #[test]
    fn roundtrips_approval_arbitration() {
        let resolved = ApprovalResolvedEvent {
            approval_id: "apr-1".to_string(),
            node_id: Some("node-desktop-a".to_string()),
            session_id: "sess-1".to_string(),
            winner_device_id: Some("phone-1".to_string()),
            resolved_at: "2026-12-11T00:00:05Z".to_string(),
            outcome: ApprovalOutcome::PermissionSelected {
                option_id: "allow-once".to_string(),
            },
            already_resolved: false,
        };
        let json = serde_json::to_value(&resolved).expect("serialize approval");
        assert_eq!(json["outcome"]["kind"], "permission_selected");
        assert_eq!(json["outcome"]["optionId"], "allow-once");
        let back: ApprovalResolvedEvent =
            serde_json::from_value(json).expect("deserialize approval");
        assert_eq!(back, resolved);
    }
}
