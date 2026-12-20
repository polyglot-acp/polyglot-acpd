//! Lifecycle hook subscription & Host RPC wire types (`ADR 0008`).
//!
//! Defines the opt-in `hookSubscriptions` manifest passed on `session.create` /
//! `session.hydrate` / `session.update`, plus the bidirectional `host.hook.invoke`
//! ↔ `host.hook.result` envelopes exchanged over Hub Protocol v1 between stateless
//! `acpd-core` and the owning Host (`polyglot-client` Desktop or `polyglot-server` Hub).

use serde::{Deserialize, Serialize};

use crate::acp::ContentBlock;

use super::{is_zero_u64, PendingPermissionPayload};

/// Minimum permitted wall-clock timeout for a blocking protocol hook invocation (ms).
pub const MIN_HOOK_TIMEOUT_MS: u64 = 50;
/// Maximum permitted wall-clock timeout for a blocking protocol hook invocation (ms).
pub const MAX_HOOK_TIMEOUT_MS: u64 = 30_000;
/// Default wall-clock timeout for `before_prompt` hook invocations (ms).
pub const DEFAULT_BEFORE_PROMPT_HOOK_TIMEOUT_MS: u64 = 2_000;
/// Default wall-clock timeout for `on_permission_request` hook invocations (ms).
pub const DEFAULT_PERMISSION_HOOK_TIMEOUT_MS: u64 = 5_000;

/// Protocol-boundary blocking hook events dispatched from `acpd-core` to the Host (`ADR 0008`).
///
/// Host-direct events (`session_start`, `session_hydrate`, `after_turn`, `session_end`) run
/// directly inside the Host's `HookPipeline` without an extra `Host -> acpd -> Host` hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtocolHookEvent {
    BeforePrompt,
    OnPermissionRequest,
}

impl ProtocolHookEvent {
    /// Returns the default wall-clock timeout in milliseconds for this event.
    pub const fn default_timeout_ms(self) -> u64 {
        match self {
            Self::BeforePrompt => DEFAULT_BEFORE_PROMPT_HOOK_TIMEOUT_MS,
            Self::OnPermissionRequest => DEFAULT_PERMISSION_HOOK_TIMEOUT_MS,
        }
    }
}

/// Failure policy applied when a blocking hook times out, errors, or loses transport (`ADR 0008`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookFailurePolicy {
    #[default]
    FailOpen,
    FailClosed,
}

/// Branch execution scope attached to `host.hook.invoke` context (`ADR 0007` + `ADR 0008`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookBranchScope {
    #[default]
    Mainline,
    SideBranch,
}

/// Decision returned by the Host in `host.hook.result` (`ADR 0008`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookAction {
    #[default]
    Continue,
    Reject,
    Allow,
    Deny,
    Ask,
}

/// Opt-in subscription entry advertised by the Host on `session.create` / `session.hydrate` / `session.update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookSubscription {
    pub event: ProtocolHookEvent,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub failure_policy: HookFailurePolicy,
}

impl HookSubscription {
    /// Resolves the effective timeout clamped to `[MIN_HOOK_TIMEOUT_MS, MAX_HOOK_TIMEOUT_MS]`.
    pub fn resolved_timeout_ms(&self) -> u64 {
        self.timeout_ms
            .unwrap_or_else(|| self.event.default_timeout_ms())
            .clamp(MIN_HOOK_TIMEOUT_MS, MAX_HOOK_TIMEOUT_MS)
    }
}

/// `host.hook.invoke` outbound RPC payload emitted by `acpd-core` to the Host (`ADR 0008`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostHookInvokeEvent {
    pub invocation_id: String,
    pub event: ProtocolHookEvent,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    #[serde(default)]
    pub workspace_path: String,
    pub agent_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    #[serde(default)]
    pub branch_scope: HookBranchScope,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    pub timeout_ms: u64,
    #[serde(default)]
    pub failure_policy: HookFailurePolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<ContentBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission: Option<PendingPermissionPayload>,
}

/// `host.hook.result` inbound reply payload sent by the Host back to `acpd-core` (`ADR 0008`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostHookResultRequest {
    pub invocation_id: String,
    pub session_id: String,
    #[serde(default)]
    pub action: HookAction,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocks: Option<Vec<ContentBlock>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_option_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_resolves_and_clamps_timeouts() {
        let sub = HookSubscription {
            event: ProtocolHookEvent::BeforePrompt,
            timeout_ms: None,
            failure_policy: HookFailurePolicy::FailOpen,
        };
        assert_eq!(
            sub.resolved_timeout_ms(),
            DEFAULT_BEFORE_PROMPT_HOOK_TIMEOUT_MS
        );

        let too_low = HookSubscription {
            event: ProtocolHookEvent::OnPermissionRequest,
            timeout_ms: Some(1),
            failure_policy: HookFailurePolicy::FailClosed,
        };
        assert_eq!(too_low.resolved_timeout_ms(), MIN_HOOK_TIMEOUT_MS);

        let too_high = HookSubscription {
            event: ProtocolHookEvent::OnPermissionRequest,
            timeout_ms: Some(999_999),
            failure_policy: HookFailurePolicy::FailOpen,
        };
        assert_eq!(too_high.resolved_timeout_ms(), MAX_HOOK_TIMEOUT_MS);
    }

    #[test]
    fn roundtrips_host_hook_wire_envelopes() {
        let invoke = HostHookInvokeEvent {
            invocation_id: "hk_1".to_string(),
            event: ProtocolHookEvent::BeforePrompt,
            session_id: "sess-1".to_string(),
            project_id: Some("proj-1".to_string()),
            workspace_path: "/workspace/demo".to_string(),
            agent_id: "agy".to_string(),
            branch_id: None,
            branch_scope: HookBranchScope::Mainline,
            mainline_epoch: 2,
            timeout_ms: 2000,
            failure_policy: HookFailurePolicy::FailClosed,
            prompt: Some("hello".to_string()),
            blocks: vec![ContentBlock::Text {
                text: "hello".to_string(),
            }],
            permission: None,
        };
        let encoded = serde_json::to_value(&invoke).expect("serialize invoke");
        assert_eq!(encoded["event"], "before_prompt");
        assert_eq!(encoded["branchScope"], "mainline");
        assert_eq!(encoded["failurePolicy"], "fail_closed");
        let back: HostHookInvokeEvent = serde_json::from_value(encoded).expect("deserialize");
        assert_eq!(back, invoke);

        let res = HostHookResultRequest {
            invocation_id: "hk_1".to_string(),
            session_id: "sess-1".to_string(),
            action: HookAction::Reject,
            reason: Some("blocked by policy".to_string()),
            ..Default::default()
        };
        let encoded_res = serde_json::to_value(&res).expect("serialize result");
        assert_eq!(encoded_res["action"], "reject");
        let back_res: HostHookResultRequest =
            serde_json::from_value(encoded_res).expect("deserialize result");
        assert_eq!(back_res, res);
    }
}
