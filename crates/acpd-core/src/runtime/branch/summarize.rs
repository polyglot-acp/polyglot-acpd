//! Natural-voice side-branch summarization on multi-turn or oversized landings (Path A native
//! `session/fork` with immediate close+delete, Path B ephemeral `session/new`, degrading cleanly
//! to verbatim fallback; `ADR 0007 §3.4`).
//!
//! - **Upstream callers:** `crate::runtime::branch::landing`.
//! - **Downstream callees:** `crate::providers::acp::client::AcpClient`, `crate::config::{RuntimeConfig, HostPolicy}`.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::sync::mpsc;
use tracing::warn;

use crate::acp::{
    parse_session_update, ContentBlock, ParsedSessionUpdate, SessionUpdateNotification,
};
use crate::client::AcpClient;
use crate::hub::{BranchHandleStatus, SideBranchRecord, TranscriptEntry};
use crate::state::{entry_branch_id, entry_is_detached};
use crate::transport::PeerEvent;

use crate::runtime::{AcpdEngine, ForkTextSinks, ManagedSession};

impl AcpdEngine {
    /// Generates a concise 1–2 sentence natural summary for multi-turn or oversized side-branch
    /// landings (`ADR 0007 §3.4`).
    ///
    /// - Path A: Native `session/fork` on the branch's live ACP connection (reusing KV cache),
    ///   immediately closing + deleting the temporary forked session so the parent branch stays
    ///   completely unpolluted.
    /// - Path B: Ephemeral `session/new` seeded with the branch's turns + summarization prompt,
    ///   cleanly closed/killed after collecting output.
    /// - Degrades gracefully to `None` (folded verbatim) on any error, timeout, or empty output.
    pub(super) async fn summarize_branch(&self, ctx: BranchSummaryContext) -> Option<String> {
        if let Some(fork_target) = ctx.live_fork_target {
            match self.summarize_via_native_fork(fork_target, &ctx.cwd).await {
                ForkSummaryOutcome::Summary(text) => return Some(text),
                ForkSummaryOutcome::TimedOut => return None,
                ForkSummaryOutcome::FallbackToEphemeral => {}
            }
        }
        self.summarize_via_ephemeral_session(
            &ctx.agent_profile_id,
            &ctx.cwd,
            &ctx.env_overrides,
            &ctx.config_overrides,
            &ctx.branch_turns_text,
        )
        .await
    }

    async fn summarize_via_native_fork(
        &self,
        target: LiveForkTarget,
        cwd: &str,
    ) -> ForkSummaryOutcome {
        let fork_timeout = Duration::from_millis(
            self.inner
                .summary_fork_timeout_ms
                .load(Ordering::Relaxed)
                .max(50),
        );
        let deadline = Instant::now() + fork_timeout;
        let LiveForkTarget {
            client,
            acp_sid,
            supports_close,
            supports_delete,
            fork_sinks,
        } = target;

        let fork_res = match tokio::time::timeout(
            fork_timeout,
            client.fork_session(&acp_sid, cwd, Vec::new()),
        )
        .await
        {
            Ok(Ok(res)) => res,
            Ok(Err(err)) => {
                warn!("branch native session/fork summarization failed to fork: {err}");
                return ForkSummaryOutcome::FallbackToEphemeral;
            }
            Err(_) => {
                warn!("branch native session/fork timed out during fork_session");
                return ForkSummaryOutcome::TimedOut;
            }
        };

        let forked_sid = fork_res.session_id.trim().to_string();
        if forked_sid.is_empty() {
            return ForkSummaryOutcome::FallbackToEphemeral;
        }

        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        if let Ok(mut sinks) = fork_sinks.lock() {
            sinks.insert(forked_sid.clone(), tx);
        }

        let remaining = deadline
            .saturating_duration_since(Instant::now())
            .max(Duration::from_millis(10));
        let summary_prompt = self.inner.config.host_policy.branch_summary_prompt.clone();
        let prompt_outcome = tokio::time::timeout(
            remaining,
            client.prompt(
                &forked_sid,
                vec![ContentBlock::Text {
                    text: summary_prompt,
                }],
            ),
        )
        .await;

        let drain_grace = self.inner.config.runtime.timeouts.stream_drain_grace;
        let disposal_timeout = self.inner.config.runtime.timeouts.upstream_disposal;
        let mut collected = String::new();
        let result = match prompt_outcome {
            Ok(Ok(_)) => {
                tokio::task::yield_now().await;
                while let Ok(chunk) = rx.try_recv() {
                    collected.push_str(&chunk);
                }
                if collected.trim().is_empty() {
                    if let Ok(Some(chunk)) = tokio::time::timeout(drain_grace, rx.recv()).await {
                        collected.push_str(&chunk);
                        while let Ok(more) = rx.try_recv() {
                            collected.push_str(&more);
                        }
                    }
                }
                let trimmed = collected.trim().to_string();
                if trimmed.is_empty() {
                    ForkSummaryOutcome::FallbackToEphemeral
                } else {
                    ForkSummaryOutcome::Summary(trimmed)
                }
            }
            Ok(Err(err)) => {
                warn!("branch native fork summarization prompt failed: {err}");
                ForkSummaryOutcome::FallbackToEphemeral
            }
            Err(_) => {
                warn!("branch native fork summarization timed out");
                let _ = client.cancel(&forked_sid).await;
                ForkSummaryOutcome::TimedOut
            }
        };

        // Immediately close + delete the temporary forked session so the original branch stays
        // completely unpolluted (`#12`).
        let _ = tokio::time::timeout(
            disposal_timeout,
            client.dispose_session(&forked_sid, supports_close, supports_delete),
        )
        .await;
        if let Ok(mut sinks) = fork_sinks.lock() {
            sinks.remove(&forked_sid);
        }

        result
    }

    // Legacy complexity (34/25); split during follow-up refactor.
    #[allow(clippy::cognitive_complexity)]
    async fn summarize_via_ephemeral_session(
        &self,
        agent_profile_id: &str,
        cwd: &str,
        env_overrides: &BTreeMap<String, String>,
        config_overrides: &BTreeMap<String, String>,
        branch_turns_text: &str,
    ) -> Option<String> {
        if branch_turns_text.trim().is_empty() {
            return None;
        }
        let manifest = self.find_manifest(agent_profile_id).await?;
        let ephemeral_timeout = Duration::from_millis(
            self.inner
                .summary_ephemeral_timeout_ms
                .load(Ordering::Relaxed)
                .max(50),
        );
        let deadline = Instant::now() + ephemeral_timeout;

        let mut connected = match tokio::time::timeout(
            ephemeral_timeout,
            self.inner
                .transport_factory
                .connect(&manifest, cwd, env_overrides),
        )
        .await
        {
            Ok(Ok(conn)) => conn,
            Ok(Err(err)) => {
                warn!("ephemeral summarization connect failed for \"{agent_profile_id}\": {err}");
                return None;
            }
            Err(_) => {
                warn!("ephemeral summarization connect timed out for \"{agent_profile_id}\"");
                return None;
            }
        };

        let client = AcpClient::new(connected.peer);
        let (tx, mut rx) = mpsc::unbounded_channel::<String>();
        let mut events = connected.events;
        let pump_manifest = manifest.clone();
        let pump_handle = tokio::spawn(async move {
            while let Some(event) = events.recv().await {
                match event {
                    PeerEvent::Notification { method, params } => {
                        if !pump_manifest.is_session_update_notification(&method) {
                            continue;
                        }
                        let Some(val) = params else { continue };
                        let Ok(notif) = serde_json::from_value::<SessionUpdateNotification>(val)
                        else {
                            continue;
                        };
                        if let ParsedSessionUpdate::AgentMessageChunk { text, .. } =
                            parse_session_update(&notif.update)
                        {
                            let _ = tx.send(text);
                        }
                    }
                    PeerEvent::IncomingRequest(incoming) => {
                        let reply = if incoming.method == "session/request_permission" {
                            json!({ "outcome": { "outcome": "cancelled" } })
                        } else {
                            json!({ "action": "cancel" })
                        };
                        let _ = incoming.responder.reply_result(reply).await;
                    }
                    PeerEvent::Closed => break,
                    PeerEvent::WireLog(_) | PeerEvent::ProtocolError(_) => {}
                }
            }
        });

        let client_meta = if manifest.capabilities.client_initialize_meta.is_null() {
            None
        } else {
            Some(manifest.capabilities.client_initialize_meta.clone())
        };
        let mut ephemeral_sid: Option<String> = None;
        let mut supports_close = false;
        let mut supports_delete = false;

        let summary_result: Option<String> = 'run: {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break 'run None;
            }
            let init_res = match tokio::time::timeout(
                rem,
                client.initialize("polyglot-acpd", env!("CARGO_PKG_VERSION"), client_meta),
            )
            .await
            {
                Ok(Ok(res)) => res,
                _ => break 'run None,
            };
            supports_close = init_res.supports_close_session();
            supports_delete = init_res.supports_delete_session();

            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break 'run None;
            }
            let new_res =
                match tokio::time::timeout(rem, client.new_session(cwd, Vec::new(), None)).await {
                    Ok(Ok(res)) if !res.session_id.trim().is_empty() => res,
                    _ => break 'run None,
                };
            let sid = new_res.session_id.clone();
            ephemeral_sid = Some(sid.clone());

            let disposal_timeout = self.inner.config.runtime.timeouts.upstream_disposal;
            let drain_grace = self.inner.config.runtime.timeouts.stream_drain_grace;
            if let Some(model_val) = config_overrides.get("model") {
                let rem = deadline.saturating_duration_since(Instant::now());
                if !rem.is_zero() {
                    let _ = tokio::time::timeout(
                        rem.min(disposal_timeout),
                        client.set_config_option(&sid, "model", model_val),
                    )
                    .await;
                }
            }

            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break 'run None;
            }
            let prompt_text = self
                .inner
                .config
                .host_policy
                .format_ephemeral_summary_prompt(branch_turns_text);
            match tokio::time::timeout(
                rem,
                client.prompt(&sid, vec![ContentBlock::Text { text: prompt_text }]),
            )
            .await
            {
                Ok(Ok(_)) => {
                    tokio::task::yield_now().await;
                    let mut collected = String::new();
                    while let Ok(chunk) = rx.try_recv() {
                        collected.push_str(&chunk);
                    }
                    if collected.trim().is_empty() {
                        if let Ok(Some(chunk)) = tokio::time::timeout(drain_grace, rx.recv()).await
                        {
                            collected.push_str(&chunk);
                            while let Ok(more) = rx.try_recv() {
                                collected.push_str(&more);
                            }
                        }
                    }
                    let trimmed = collected.trim().to_string();
                    (!trimmed.is_empty()).then_some(trimmed)
                }
                Ok(Err(err)) => {
                    warn!(
                        "ephemeral summarization prompt failed for \"{agent_profile_id}\": {err}"
                    );
                    None
                }
                Err(_) => {
                    warn!("ephemeral summarization prompt timed out for \"{agent_profile_id}\"");
                    let _ = client.cancel(&sid).await;
                    None
                }
            }
        };

        if let Some(sid) = ephemeral_sid.as_deref() {
            let _ = tokio::time::timeout(
                self.inner.config.runtime.timeouts.upstream_disposal,
                client.dispose_session(sid, supports_close, supports_delete),
            )
            .await;
        }
        client.close().await;
        if let Some(mut child) = connected.child.take() {
            child.kill_tree().await;
        }
        pump_handle.abort();

        summary_result
    }
}

struct LiveForkTarget {
    client: AcpClient,
    acp_sid: String,
    supports_close: bool,
    supports_delete: bool,
    fork_sinks: ForkTextSinks,
}

pub(super) struct BranchSummaryContext {
    agent_profile_id: String,
    cwd: String,
    env_overrides: BTreeMap<String, String>,
    config_overrides: BTreeMap<String, String>,
    live_fork_target: Option<LiveForkTarget>,
    branch_turns_text: String,
}

enum ForkSummaryOutcome {
    Summary(String),
    TimedOut,
    FallbackToEphemeral,
}

pub(super) fn build_branch_summary_context(
    sess: &ManagedSession,
    branch: &SideBranchRecord,
    max_transcript_chars: usize,
) -> BranchSummaryContext {
    let branch_id = &branch.branch_id;
    let cwd = branch
        .worktree_path
        .clone()
        .unwrap_or_else(|| sess.state.header.workspace_path.clone());
    let config_overrides = sess
        .branch_runtime
        .get(branch_id)
        .map(|m| m.config_overrides.clone())
        .unwrap_or_default();

    // Path A eligibility: live handle exists, peer is open, provider supports `session/fork`,
    // and branch is NOT currently blocked mid-turn (to avoid self-deadlock on MCP return).
    let live_fork_target = if !sess.active_branch_turns.contains(branch_id) {
        sess.live_branches.get(branch_id).and_then(|live| {
            if live.client.peer().is_closed() || !live.init_result.supports_fork_session() {
                return None;
            }
            let acp_sid = sess
                .state
                .branch_handles
                .iter()
                .rev()
                .find(|h| h.branch_id == *branch_id && h.status == BranchHandleStatus::Active)
                .map(|h| h.acp_session_id.clone())?;
            Some(LiveForkTarget {
                client: live.client.clone(),
                acp_sid,
                supports_close: live.init_result.supports_close_session(),
                supports_delete: live.init_result.supports_delete_session(),
                fork_sinks: Arc::clone(&live.fork_sinks),
            })
        })
    } else {
        None
    };

    let branch_turns_text =
        build_branch_transcript_for_summary(&sess.state.entries, branch_id, max_transcript_chars);

    BranchSummaryContext {
        agent_profile_id: branch.agent_profile_id.clone(),
        cwd,
        env_overrides: sess.env_overrides.clone(),
        config_overrides,
        live_fork_target,
        branch_turns_text,
    }
}

fn build_branch_transcript_for_summary(
    entries: &[TranscriptEntry],
    branch_id: &str,
    max_transcript_chars: usize,
) -> String {
    let mut parts: Vec<String> = Vec::new();
    for entry in entries {
        if entry_is_detached(entry) || entry_branch_id(entry) != Some(branch_id) {
            continue;
        }
        match entry {
            TranscriptEntry::UserPrompt { text, .. } if !text.trim().is_empty() => {
                parts.push(format!("User: {}", text.trim()));
            }
            TranscriptEntry::AssistantMessage { text, .. } if !text.trim().is_empty() => {
                parts.push(format!("Assistant: {}", text.trim()));
            }
            _ => {}
        }
    }
    let joined = parts.join("\n\n");
    let total_chars = joined.chars().count();
    if total_chars <= max_transcript_chars {
        joined
    } else {
        let skip = total_chars - max_transcript_chars;
        let tail: String = joined.chars().skip(skip).collect();
        format!("…{tail}")
    }
}
