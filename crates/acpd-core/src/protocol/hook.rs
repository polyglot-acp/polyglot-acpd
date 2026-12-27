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
    /// Engine invokes this hook before dispatching a prompt turn; host may continue, rewrite, or reject.
    BeforePrompt,
    /// Engine invokes this hook before surfacing an interactive permission prompt; host may allow, deny, or ask.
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
    /// Engine proceeds with default behavior when the hook times out or fails; host sets it on subscription.
    #[default]
    FailOpen,
    /// Engine rejects or blocks the guarded action when the hook times out or fails; host sets it on subscription.
    FailClosed,
}

/// Branch execution scope attached to `host.hook.invoke` context (`ADR 0007` + `ADR 0008`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookBranchScope {
    /// Engine signals that the guarded turn runs on the primary session mainline.
    #[default]
    Mainline,
    /// Engine signals that the guarded turn runs on an attached side branch.
    SideBranch,
}

/// Decision returned by the Host in `host.hook.result` (`ADR 0008`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookAction {
    /// Host permits `before_prompt` execution to proceed, optionally with rewritten prompt or blocks.
    #[default]
    Continue,
    /// Host blocks `before_prompt` execution before the prompt reaches the provider.
    Reject,
    /// Host approves `on_permission_request` without prompting attached clients.
    Allow,
    /// Host denies `on_permission_request` without prompting attached clients.
    Deny,
    /// Host defers `on_permission_request` to normal interactive client approval arbitration.
    Ask,
}

/// Opt-in subscription entry advertised by the Host on `session.create` / `session.hydrate` / `session.update`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HookSubscription {
    /// Host selects the protocol-boundary hook event to intercept; engine reads it on dispatch without mutation.
    pub event: ProtocolHookEvent,
    /// Host optionally sets the hook wall-clock timeout in milliseconds; engine clamps it on invocation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    /// Host sets fail-open or fail-closed fallback policy; engine enforces it read-only on timeout or transport loss.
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
    /// Engine mints a unique ID per blocking hook invocation; host echoes it verbatim in `host.hook.result`.
    pub invocation_id: String,
    /// Engine identifies which lifecycle hook boundary triggered; host treats it as read-only.
    pub event: ProtocolHookEvent,
    /// Engine identifies the session whose hook triggered; host echoes it in `host.hook.result`.
    pub session_id: String,
    /// Engine attaches the session's owning project ID when present; host treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Engine supplies the session's current workspace path for policy evaluation; host treats it as read-only.
    #[serde(default)]
    pub workspace_path: String,
    /// Engine attaches the active provider ID for policy evaluation; host treats it as read-only.
    pub agent_id: String,
    /// Engine sets the active side-branch ID when invoked from a branch; host treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    /// Engine indicates whether this invocation originated on mainline or a side branch; host treats it as read-only.
    #[serde(default)]
    pub branch_scope: HookBranchScope,
    /// Engine snapshots the current mainline epoch at hook dispatch; host treats it as read-only.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub mainline_epoch: u64,
    /// Engine publishes the clamped wall-clock deadline in milliseconds; host treats it as read-only.
    pub timeout_ms: u64,
    /// Engine echoes the subscription's failure policy for observability; host treats it as read-only.
    #[serde(default)]
    pub failure_policy: HookFailurePolicy,
    /// Engine attaches the candidate prompt text for `before_prompt` hooks; host may return a rewritten value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// Engine attaches candidate multimodal blocks for `before_prompt` hooks; host may return rewritten blocks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<ContentBlock>,
    /// Engine attaches the pending permission request for `on_permission_request` hooks; host treats it as read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission: Option<PendingPermissionPayload>,
}

/// `host.hook.result` inbound reply payload sent by the Host back to `acpd-core` (`ADR 0008`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostHookResultRequest {
    /// Host echoes the `invocation_id` from `host.hook.invoke`; engine matches and consumes it once.
    pub invocation_id: String,
    /// Host echoes the target session ID for validation; engine verifies it against the pending invocation.
    pub session_id: String,
    /// Host selects the hook verdict (`continue`, `reject`, `allow`, `deny`, `ask`); engine enforces it read-only.
    #[serde(default)]
    pub action: HookAction,
    /// Host optionally supplies a human-readable rejection or denial reason; engine surfaces it read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Host optionally provides rewritten prompt text on `continue`; engine applies it only to the current turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// Host optionally provides rewritten multimodal blocks on `continue`; engine applies them only to the current turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocks: Option<Vec<ContentBlock>>,
    /// Host optionally chooses a specific ACP permission option ID on `allow` or `deny`; engine forwards it verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_option_id: Option<String>,
    /// Host optionally reports an internal hook execution error; engine applies `failure_policy` read-only.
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
