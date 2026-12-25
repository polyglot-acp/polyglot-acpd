//! Typed inbound command routing for [`crate::engine::AcpdEngine`].

use serde_json::Value;

use super::{
    ApprovalDecideRequest, ChildCompletedEvent, HostHookResultRequest,
    NodeFileTransferAbortRequest, NodeFileTransferChunkRequest, NodeFileTransferCommitRequest,
    NodeFileTransferInitRequest, ProjectAddRequest, ProjectRemoveRequest, ProjectUpdateRequest,
    PromptCancelRequest, PromptQueueControlRequest, PromptSendRequest, ProviderAuthCancelRequest,
    ProviderAuthRequest, ProviderLogoutRequest, ProviderProbeRequest, ProviderQueryRequest,
    ProviderRemoveRequest, ProviderUpsertRequest, SendToSessionRequest,
    SessionBackgroundTaskCancelRequest, SessionBranchBroadcastRequest, SessionBranchCancelRequest,
    SessionBranchDisposeRequest, SessionBranchForkRequest, SessionBranchLandBatchRequest,
    SessionBranchLandRequest, SessionBranchPeekRequest, SessionBranchPruneRequest,
    SessionBranchRestoreRequest, SessionBranchSendRequest, SessionBranchUpdateRequest,
    SessionCompactRequest, SessionConfigSetRequest, SessionCreateRequest, SessionDiffsReadRequest,
    SessionDisconnectRequest, SessionEntryAppendRequest, SessionForkRequest,
    SessionGoalControlRequest, SessionHydrateRequest, SessionIdRequest,
    SessionMainlineResetRequest, SessionMainlineUndoResetRequest, SessionSearchRequest,
    SessionSubscribeRequest, SessionSwitchProviderRequest, SessionUnsubscribeRequest,
    SessionUpdateRequest,
};

/// Failure modes when parsing an incoming [`Envelope`] into a strongly typed [`InboundCommand`].
#[derive(Debug)]
pub enum InboundParseError {
    /// Valid protocol notifications/acks that `AcpdEngine` intentionally ignores.
    Ignored,
    /// Desktop host RPCs defined in Hub Protocol v1 that headless `acpd` does not execute.
    UnsupportedInHeadlessAcpd(String),
    /// Unrecognized message type.
    UnsupportedType(String),
    /// Recognized message type whose JSON payload failed typed deserialization.
    InvalidPayload(serde_json::Error),
}

/// Strongly typed inbound command set handled by [`crate::engine::AcpdEngine`].
#[derive(Debug, Clone)]
pub enum InboundCommand {
    ProjectsList,
    ProjectsAdd(ProjectAddRequest),
    ProjectsUpdate(ProjectUpdateRequest),
    ProjectsRemove(ProjectRemoveRequest),
    SessionList,
    SessionCreate(SessionCreateRequest),
    SessionHydrate(SessionHydrateRequest),
    SessionUpdate(SessionUpdateRequest),
    SessionDelete(SessionIdRequest),
    SessionDisconnect(SessionDisconnectRequest),
    SessionFork(SessionForkRequest),
    SessionSwitchProvider(SessionSwitchProviderRequest),
    SessionCompact(SessionCompactRequest),
    SessionGoalControl(SessionGoalControlRequest),
    SessionMainlineReset(SessionMainlineResetRequest),
    SessionMainlineUndoReset(SessionMainlineUndoResetRequest),
    SessionBranchDispose(SessionBranchDisposeRequest),
    SessionBranchBroadcast(SessionBranchBroadcastRequest),
    SessionBranchFork(SessionBranchForkRequest),
    SessionBranchLand(SessionBranchLandRequest),
    SessionBranchLandBatch(SessionBranchLandBatchRequest),
    SessionBranchCancel(SessionBranchCancelRequest),
    SessionBranchPrune(SessionBranchPruneRequest),
    SessionBranchPeek(SessionBranchPeekRequest),
    SessionBranchSend(SessionBranchSendRequest),
    SessionBranchUpdate(SessionBranchUpdateRequest),
    SessionBranchRestore(SessionBranchRestoreRequest),
    SessionEntryAppend(SessionEntryAppendRequest),
    SessionDiffsRead(SessionDiffsReadRequest),
    SessionSubscribe(SessionSubscribeRequest),
    SessionUnsubscribe(SessionUnsubscribeRequest),
    SessionConfigSet(SessionConfigSetRequest),
    SessionSearch(SessionSearchRequest),
    PromptSend(PromptSendRequest),
    PromptCancel(PromptCancelRequest),
    SessionBackgroundTaskCancel(SessionBackgroundTaskCancelRequest),
    PromptQueueControl(PromptQueueControlRequest),
    ApprovalDecide(ApprovalDecideRequest),
    HostHookResult(HostHookResultRequest),
    SendToSession(SendToSessionRequest),
    ChildCompleted(ChildCompletedEvent),
    ProvidersUpsert(ProviderUpsertRequest),
    ProvidersRemove(ProviderRemoveRequest),
    ProviderProbe(ProviderProbeRequest),
    ProviderAuth(ProviderAuthRequest),
    ProviderAuthCancel(ProviderAuthCancelRequest),
    ProviderLogout(ProviderLogoutRequest),
    ProviderQuery(ProviderQueryRequest),
    NodeFileTransferInit(NodeFileTransferInitRequest),
    NodeFileTransferChunk(NodeFileTransferChunkRequest),
    NodeFileTransferCommit(NodeFileTransferCommitRequest),
    NodeFileTransferAbort(NodeFileTransferAbortRequest),
}

/// Session-exclusive compaction lock policy evaluated centrally before command dispatch (`ADR 0004 v2`).
///
/// Compaction acts as a high-priority exclusive session lock with **default-deny** semantics:
/// every `InboundCommand` variant must explicitly opt into `Allow` (read-only / node-global /
/// explicitly compaction-safe queue & cancel controls); all other session-targeting commands
/// return `RequireNotCompacting` and are rejected centrally while compaction is active.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionLockPolicy<'a> {
    /// Allowed even while a session compaction pass is active.
    Allow,
    /// Rejected centrally while `session_id` holds the exclusive compaction lock.
    RequireNotCompacting {
        session_id: &'a str,
        error_code: &'static str,
    },
}

impl InboundCommand {
    /// Classifies this command under the exhaustive default-deny session compaction gate (`ADR 0004 v2`).
    ///
    /// Intentionally uses an exhaustive match without wildcards so any newly added `InboundCommand`
    /// variant must explicitly declare whether it is safe under an active session compaction lock.
    pub fn compaction_lock_policy(&self) -> CompactionLockPolicy<'_> {
        match self {
            // Node-global / project / provider / file-transfer commands (not scoped to a compacting session).
            Self::ProjectsList
            | Self::ProjectsAdd(_)
            | Self::ProjectsUpdate(_)
            | Self::ProjectsRemove(_)
            | Self::SessionList
            | Self::SessionCreate(_)
            | Self::ProvidersUpsert(_)
            | Self::ProvidersRemove(_)
            | Self::ProviderProbe(_)
            | Self::ProviderAuth(_)
            | Self::ProviderAuthCancel(_)
            | Self::ProviderLogout(_)
            | Self::ProviderQuery(_)
            | Self::NodeFileTransferInit(_)
            | Self::NodeFileTransferChunk(_)
            | Self::NodeFileTransferCommit(_)
            | Self::NodeFileTransferAbort(_) => CompactionLockPolicy::Allow,

            // Read-only session observation & inspection.
            Self::SessionSubscribe(_)
            | Self::SessionUnsubscribe(_)
            | Self::SessionSearch(_)
            | Self::SessionDiffsRead(_)
            | Self::SessionBranchPeek(_) => CompactionLockPolicy::Allow,

            // Explicitly compaction-safe controls:
            // - `PromptSend` queues FIFO or cancels on explicit `force_interrupt` (never runs concurrently).
            // - `PromptCancel` cancels the in-flight compaction pass.
            // - `ApprovalDecide` resolves any pending approval.
            // - `HostHookResult` settles an already in-flight `acpd -> Host` hook invocation.
            // - `SessionDisconnect` / `SessionDelete` explicitly tear down the session.
            Self::PromptSend(_)
            | Self::PromptCancel(_)
            | Self::SessionBackgroundTaskCancel(_)
            | Self::ApprovalDecide(_)
            | Self::HostHookResult(_)
            | Self::ChildCompleted(_)
            | Self::SessionDisconnect(_)
            | Self::SessionDelete(_) => CompactionLockPolicy::Allow,

            // Queue edits/pause/remove/clear are safe during compaction; `resume` must NOT drain
            // a live turn concurrently while compaction holds the session lock.
            Self::PromptQueueControl(req) => {
                if req.action.eq_ignore_ascii_case("resume") {
                    CompactionLockPolicy::RequireNotCompacting {
                        session_id: &req.session_id,
                        error_code: "session_busy",
                    }
                } else {
                    CompactionLockPolicy::Allow
                }
            }

            // Duplicate compaction request preserves dedicated `already_compacting` error code.
            Self::SessionCompact(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "already_compacting",
            },

            // Default-deny for ALL session-mutating commands (config, update, provider switch,
            // hydrate, fork, goal, mainline reset/undo, side-branch mutations, entry append, delegation).
            Self::SessionHydrate(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionUpdate(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionFork(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.source_session_id,
                error_code: "session_busy",
            },
            Self::SessionSwitchProvider(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionGoalControl(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionMainlineReset(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionMainlineUndoReset(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchDispose(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchBroadcast(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchFork(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchLand(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchLandBatch(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchCancel(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchPrune(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchSend(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchUpdate(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionBranchRestore(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionEntryAppend(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SessionConfigSet(req) => CompactionLockPolicy::RequireNotCompacting {
                session_id: &req.session_id,
                error_code: "session_busy",
            },
            Self::SendToSession(req) => match req.session_id.as_deref().map(str::trim) {
                Some(sid) if !sid.is_empty() => CompactionLockPolicy::RequireNotCompacting {
                    session_id: sid,
                    error_code: "session_busy",
                },
                _ => CompactionLockPolicy::Allow,
            },
        }
    }

    /// Parses a wire `message_type` + `payload` pair into a strongly typed command.
    pub fn parse(message_type: &str, payload: Value) -> Result<Self, InboundParseError> {
        let decode = |err| InboundParseError::InvalidPayload(err);
        match message_type {
            "ack" | "node.presence" | "node.heartbeat" | "approval.resolved" => {
                Err(InboundParseError::Ignored)
            }
            "projects.list" => Ok(Self::ProjectsList),
            "projects.add" => serde_json::from_value(payload)
                .map(Self::ProjectsAdd)
                .map_err(decode),
            "projects.update" => serde_json::from_value(payload)
                .map(Self::ProjectsUpdate)
                .map_err(decode),
            "projects.remove" => serde_json::from_value(payload)
                .map(Self::ProjectsRemove)
                .map_err(decode),
            "session.list" => Ok(Self::SessionList),
            "session.create" => serde_json::from_value(payload)
                .map(Self::SessionCreate)
                .map_err(decode),
            "session.hydrate" => serde_json::from_value(payload)
                .map(Self::SessionHydrate)
                .map_err(decode),
            "session.update" => serde_json::from_value(payload)
                .map(Self::SessionUpdate)
                .map_err(decode),
            "session.delete" => serde_json::from_value(payload)
                .map(Self::SessionDelete)
                .map_err(decode),
            "session.disconnect" => serde_json::from_value(payload)
                .map(Self::SessionDisconnect)
                .map_err(decode),
            "session.fork" => serde_json::from_value(payload)
                .map(Self::SessionFork)
                .map_err(decode),
            "session.switch_provider" => serde_json::from_value(payload)
                .map(Self::SessionSwitchProvider)
                .map_err(decode),
            "session.compact" => serde_json::from_value(payload)
                .map(Self::SessionCompact)
                .map_err(decode),
            "session.goal.control" => serde_json::from_value(payload)
                .map(Self::SessionGoalControl)
                .map_err(decode),
            "session.mainline.reset" => serde_json::from_value(payload)
                .map(Self::SessionMainlineReset)
                .map_err(decode),
            "session.mainline.undo_reset" => serde_json::from_value(payload)
                .map(Self::SessionMainlineUndoReset)
                .map_err(decode),
            "session.branch.dispose" => serde_json::from_value(payload)
                .map(Self::SessionBranchDispose)
                .map_err(decode),
            "session.branch.broadcast" => serde_json::from_value(payload)
                .map(Self::SessionBranchBroadcast)
                .map_err(decode),
            "session.branch.fork" => serde_json::from_value(payload)
                .map(Self::SessionBranchFork)
                .map_err(decode),
            "session.branch.land" => serde_json::from_value(payload)
                .map(Self::SessionBranchLand)
                .map_err(decode),
            "session.branch.land_batch" => serde_json::from_value(payload)
                .map(Self::SessionBranchLandBatch)
                .map_err(decode),
            "session.branch.cancel" => serde_json::from_value(payload)
                .map(Self::SessionBranchCancel)
                .map_err(decode),
            "session.branch.prune" => serde_json::from_value(payload)
                .map(Self::SessionBranchPrune)
                .map_err(decode),
            "session.branch.peek" => serde_json::from_value(payload)
                .map(Self::SessionBranchPeek)
                .map_err(decode),
            "session.branch.send" => serde_json::from_value(payload)
                .map(Self::SessionBranchSend)
                .map_err(decode),
            "session.branch.update" => serde_json::from_value(payload)
                .map(Self::SessionBranchUpdate)
                .map_err(decode),
            "session.branch.restore" => serde_json::from_value(payload)
                .map(Self::SessionBranchRestore)
                .map_err(decode),
            "session.entry.append" => serde_json::from_value(payload)
                .map(Self::SessionEntryAppend)
                .map_err(decode),
            "session.diffs.read" => serde_json::from_value(payload)
                .map(Self::SessionDiffsRead)
                .map_err(decode),
            "session.subscribe" => serde_json::from_value(payload)
                .map(Self::SessionSubscribe)
                .map_err(decode),
            "session.unsubscribe" => serde_json::from_value(payload)
                .map(Self::SessionUnsubscribe)
                .map_err(decode),
            "session.config.set" => serde_json::from_value(payload)
                .map(Self::SessionConfigSet)
                .map_err(decode),
            "session.search" => serde_json::from_value(payload)
                .map(Self::SessionSearch)
                .map_err(decode),
            "prompt.send" | "session.prompt" => serde_json::from_value(payload)
                .map(Self::PromptSend)
                .map_err(decode),
            "prompt.cancel" => serde_json::from_value(payload)
                .map(Self::PromptCancel)
                .map_err(decode),
            "session.background_task.cancel" => serde_json::from_value(payload)
                .map(Self::SessionBackgroundTaskCancel)
                .map_err(decode),
            "prompt.queue.control" => serde_json::from_value(payload)
                .map(Self::PromptQueueControl)
                .map_err(decode),
            "approval.decide" | "approval.decision" => serde_json::from_value(payload)
                .map(Self::ApprovalDecide)
                .map_err(decode),
            "host.hook.result" => serde_json::from_value(payload)
                .map(Self::HostHookResult)
                .map_err(decode),
            "orchestration.send_to_session" | "session.dispatch" => serde_json::from_value(payload)
                .map(Self::SendToSession)
                .map_err(decode),
            "orchestration.child_completed" => serde_json::from_value(payload)
                .map(Self::ChildCompleted)
                .map_err(decode),
            "providers.upsert" => serde_json::from_value(payload)
                .map(Self::ProvidersUpsert)
                .map_err(decode),
            "providers.remove" => serde_json::from_value(payload)
                .map(Self::ProvidersRemove)
                .map_err(decode),
            "provider.probe" => serde_json::from_value(payload)
                .map(Self::ProviderProbe)
                .map_err(decode),
            "provider.auth" => serde_json::from_value(payload)
                .map(Self::ProviderAuth)
                .map_err(decode),
            "provider.auth.cancel" => serde_json::from_value(payload)
                .map(Self::ProviderAuthCancel)
                .map_err(decode),
            "provider.logout" => serde_json::from_value(payload)
                .map(Self::ProviderLogout)
                .map_err(decode),
            "provider.query" => serde_json::from_value(payload)
                .map(Self::ProviderQuery)
                .map_err(decode),
            "node.file.transfer.init" => serde_json::from_value(payload)
                .map(Self::NodeFileTransferInit)
                .map_err(decode),
            "node.file.transfer.chunk" => serde_json::from_value(payload)
                .map(Self::NodeFileTransferChunk)
                .map_err(decode),
            "node.file.transfer.commit" => serde_json::from_value(payload)
                .map(Self::NodeFileTransferCommit)
                .map_err(decode),
            "node.file.transfer.abort" => serde_json::from_value(payload)
                .map(Self::NodeFileTransferAbort)
                .map_err(decode),
            "session.shell" | "shell.highlight" | "shell.complete" | "node.skills.list"
            | "node.file.read" | "node.file.write" | "node.mcp.call" => Err(
                InboundParseError::UnsupportedInHeadlessAcpd(message_type.to_string()),
            ),
            other => Err(InboundParseError::UnsupportedType(other.to_string())),
        }
    }
}
