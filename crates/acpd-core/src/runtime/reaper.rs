//! Diagnostic safety-net idle reaper and resource lifecycle telemetry (`ADR 0006`).
//!
//! Primary resource cleanup belongs on normal/error lifecycle paths (`session.disconnect`,
//! `prompt.cancel`, `PeerEvent::Closed`, branch disposal, `shutdown()`). This module acts
//! strictly as an observable backstop: every intervention emits a `tracing::warn!` and records
//! bounded diagnostic telemetry so sawtooth patterns can be traced back to the leaking caller.

use std::collections::{HashSet, VecDeque};

use serde::Serialize;
use tracing::warn;

use crate::hub::SessionStatus;
use crate::now_rfc3339;

use super::{AcpdEngine, LiveAgentHandle, ManagedSession};

/// Category of safety-net intervention performed by the engine idle reaper (`ADR 0006`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReaperAction {
    DisconnectMainline,
    DisconnectSideBranch,
    EvictSession,
}

/// Bounded diagnostic record capturing a single backstop reaper intervention (`ADR 0006`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReaperInterventionRecord {
    pub timestamp: String,
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub branch_id: Option<String>,
    pub action: ReaperAction,
    pub reason: String,
    pub idle_secs: u64,
}

/// Summary counts produced by a single [`AcpdEngine::reap_idle_once`] sweep pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReaperSweepReport {
    pub disconnected_mainline: usize,
    pub disconnected_branches: usize,
    pub evicted_sessions: usize,
}

impl ReaperSweepReport {
    pub fn total_interventions(self) -> usize {
        self.disconnected_mainline + self.disconnected_branches + self.evicted_sessions
    }
}

/// Point-in-time resource & backstop reaper telemetry snapshot (`ADR 0006`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineResourceTelemetry {
    pub session_count: usize,
    pub live_mainline_count: usize,
    pub live_branch_count: usize,
    pub pending_approval_count: usize,
    pub pending_hook_count: usize,
    pub disconnect_interventions: u64,
    pub branch_disconnect_interventions: u64,
    pub evict_interventions: u64,
    pub recent_interventions: Vec<ReaperInterventionRecord>,
}

/// Internal mutable accumulator for backstop reaper intervention diagnostics.
#[derive(Debug, Default)]
pub(super) struct ReaperState {
    pub(super) disconnect_interventions: u64,
    pub(super) branch_disconnect_interventions: u64,
    pub(super) evict_interventions: u64,
    pub(super) recent_interventions: VecDeque<ReaperInterventionRecord>,
}

impl ReaperState {
    fn record(
        &mut self,
        max_recent: usize,
        session_id: String,
        branch_id: Option<String>,
        action: ReaperAction,
        reason: &'static str,
        idle_secs: u64,
    ) {
        match action {
            ReaperAction::DisconnectMainline => self.disconnect_interventions += 1,
            ReaperAction::DisconnectSideBranch => self.branch_disconnect_interventions += 1,
            ReaperAction::EvictSession => self.evict_interventions += 1,
        }
        if max_recent == 0 {
            return;
        }
        while self.recent_interventions.len() >= max_recent {
            self.recent_interventions.pop_front();
        }
        self.recent_interventions
            .push_back(ReaperInterventionRecord {
                timestamp: now_rfc3339(),
                session_id,
                branch_id,
                action,
                reason: reason.to_string(),
                idle_secs,
            });
    }
}

/// Returns `true` when `sess` has no in-flight turn, compaction, queued work, active branch turn,
/// active autonomous goal, or pending approval/hook and is in a terminal-at-rest status (`Idle` or `Error`).
fn is_session_quiescent(
    sess: &ManagedSession,
    has_pending_approval: bool,
    has_pending_hook: bool,
) -> bool {
    matches!(
        sess.state.header.status,
        SessionStatus::Idle | SessionStatus::Error
    ) && !sess.compacting
        && sess.active_compaction_gen.is_none()
        && sess.active_turn_cancel.is_none()
        && sess.detached_bg_wait_gen.is_none()
        && sess.queued_prompts.is_empty()
        && sess.steer_buffer.is_empty()
        && sess.active_branch_turns.is_empty()
        && sess.semantic.active_background_count() == 0
        && !sess
            .state
            .goal
            .as_ref()
            .is_some_and(|g| g.status == crate::acp::GoalStatus::Active)
        && !has_pending_approval
        && !has_pending_hook
}

impl AcpdEngine {
    /// Returns a point-in-time snapshot of active sessions, live ACP handles, pending
    /// approvals/hooks, and backstop reaper intervention diagnostics (`ADR 0006`).
    pub async fn resource_telemetry(&self) -> EngineResourceTelemetry {
        // Follow canonical lock order: sessions -> approvals -> pending_hooks -> reaper.
        let (session_count, live_mainline_count, live_branch_count) = {
            let sessions = self.inner.sessions.lock().await;
            let live_mainline = sessions.values().filter(|s| s.live.is_some()).count();
            let live_branches = sessions.values().map(|s| s.live_branches.len()).sum();
            (sessions.len(), live_mainline, live_branches)
        };
        let pending_approval_count = self.inner.approvals.lock().await.len();
        let pending_hook_count = self.inner.pending_hooks.lock().await.len();
        let reaper = self.inner.reaper.lock().await;
        EngineResourceTelemetry {
            session_count,
            live_mainline_count,
            live_branch_count,
            pending_approval_count,
            pending_hook_count,
            disconnect_interventions: reaper.disconnect_interventions,
            branch_disconnect_interventions: reaper.branch_disconnect_interventions,
            evict_interventions: reaper.evict_interventions,
            recent_interventions: reaper.recent_interventions.iter().cloned().collect(),
        }
    }

    /// Executes one deterministic safety-net idle reaping sweep (`ADR 0006`).
    ///
    /// - Disconnects eligible idle mainline and side-branch handles older than
    ///   `idle_reaper.idle_disconnect_ttl`.
    /// - Evicts eligible disconnected, unsubscribed sessions older than
    ///   `idle_reaper.idle_evict_ttl`.
    /// - Closes detached handles and kills OS process trees outside all engine locks.
    // Legacy complexity (27/25); split during follow-up refactor.
    #[allow(clippy::cognitive_complexity)]
    pub async fn reap_idle_once(&self) -> ReaperSweepReport {
        let cfg = &self.inner.config.runtime.idle_reaper;
        let disconnect_ttl = cfg.idle_disconnect_ttl;
        let evict_ttl = cfg.idle_evict_ttl;
        if disconnect_ttl.is_zero() && evict_ttl.is_zero() {
            return ReaperSweepReport::default();
        }

        let now = tokio::time::Instant::now();
        let mut to_close: Vec<LiveAgentHandle> = Vec::new();
        let mut evicted_sids: Vec<String> = Vec::new();
        let mut report = ReaperSweepReport::default();
        let mut new_records: Vec<(String, Option<String>, ReaperAction, &'static str, u64)> =
            Vec::new();

        {
            // Canonical lock order: sessions -> approvals -> pending_hooks.
            let mut sessions = self.inner.sessions.lock().await;
            if sessions.is_empty() {
                return report;
            }
            let approval_sessions: HashSet<String> = self
                .inner
                .approvals
                .lock()
                .await
                .values()
                .map(|entry| entry.event.session_id.clone())
                .collect();
            let hook_sessions: HashSet<String> = self
                .inner
                .pending_hooks
                .lock()
                .await
                .values()
                .map(|entry| entry.session_id.clone())
                .collect();

            let mut evict_ids: Vec<(String, u64)> = Vec::new();

            for (sid, sess) in sessions.iter_mut() {
                let idle_elapsed = now.saturating_duration_since(sess.last_activity_at);
                let has_approval = approval_sessions.contains(sid);
                let has_hook = hook_sessions.contains(sid);

                // 1. Backstop-disconnect idle side branches not executing an active turn.
                if !disconnect_ttl.is_zero()
                    && idle_elapsed >= disconnect_ttl
                    && !has_approval
                    && !has_hook
                {
                    let idle_branch_ids: Vec<String> = sess
                        .live_branches
                        .keys()
                        .filter(|bid| !sess.active_branch_turns.contains(*bid))
                        .cloned()
                        .collect();
                    for bid in idle_branch_ids {
                        if let Some(branch_live) = sess.live_branches.remove(&bid) {
                            to_close.push(branch_live);
                            report.disconnected_branches += 1;
                            new_records.push((
                                sid.clone(),
                                Some(bid),
                                ReaperAction::DisconnectSideBranch,
                                "idle_side_branch",
                                idle_elapsed.as_secs(),
                            ));
                        }
                    }
                }

                // 2. Backstop-disconnect quiescent mainline live handle.
                let quiescent = is_session_quiescent(sess, has_approval, has_hook);
                if !disconnect_ttl.is_zero()
                    && quiescent
                    && sess.live.is_some()
                    && idle_elapsed >= disconnect_ttl
                {
                    let reason = if sess.state.header.status == SessionStatus::Error {
                        "stale_error_session"
                    } else {
                        "host_missed_disconnect"
                    };
                    if let Some(live) = sess.detach_live() {
                        to_close.push(live);
                        report.disconnected_mainline += 1;
                        new_records.push((
                            sid.clone(),
                            None,
                            ReaperAction::DisconnectMainline,
                            reason,
                            idle_elapsed.as_secs(),
                        ));
                    }
                }

                // 3. Backstop-evict long-idle, disconnected, unsubscribed sessions from memory.
                if !evict_ttl.is_zero()
                    && quiescent
                    && sess.live.is_none()
                    && sess.live_branches.is_empty()
                    && sess.subscribers == 0
                    && idle_elapsed >= evict_ttl
                {
                    evict_ids.push((sid.clone(), idle_elapsed.as_secs()));
                }
            }

            for (sid, idle_secs) in evict_ids {
                if sessions.remove(&sid).is_some() {
                    report.evicted_sessions += 1;
                    evicted_sids.push(sid.clone());
                    new_records.push((
                        sid,
                        None,
                        ReaperAction::EvictSession,
                        "idle_session_eviction",
                        idle_secs,
                    ));
                }
            }
        }

        let had_evictions = !evicted_sids.is_empty();
        for sid in evicted_sids {
            let payload = crate::hub::SessionEvictedEvent {
                session_id: sid,
                reason: "idle_session_eviction".to_string(),
            };
            if let Ok(mut env) = crate::hub::Envelope::from_typed(
                super::new_msg_id(),
                "session.evicted",
                now_rfc3339(),
                &payload,
            ) {
                env.node_id = Some(self.inner.config.node_id.clone());
                self.emit(env);
            }
        }
        if had_evictions {
            self.emit(self.build_incremental_inventory_envelope().await);
        }

        if !new_records.is_empty() {
            let max_recent = cfg.max_recent_interventions;
            let mut reaper = self.inner.reaper.lock().await;
            for (sid, bid, action, reason, idle_secs) in new_records {
                warn!(
                    session_id = %sid,
                    branch_id = ?bid,
                    action = ?action,
                    reason = %reason,
                    idle_secs = idle_secs,
                    "acpd backstop idle reaper intervened (investigate upstream host/path if sawtooth persists)"
                );
                reaper.record(max_recent, sid, bid, action, reason, idle_secs);
            }
        }

        for mut live in to_close {
            live.client.close().await;
            if let Some(mut child) = live.child.take() {
                child.kill_tree().await;
            }
        }

        report
    }
}
