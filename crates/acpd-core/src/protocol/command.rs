//! Typed inbound command routing for [`crate::engine::AcpdEngine`].

use serde_json::Value;

use super::{
    ApprovalDecideRequest, NodeFileTransferAbortRequest, NodeFileTransferChunkRequest,
    NodeFileTransferCommitRequest, NodeFileTransferInitRequest, ProjectAddRequest,
    ProjectRemoveRequest, ProjectUpdateRequest, PromptCancelRequest, PromptQueueControlRequest,
    PromptSendRequest, ProviderAuthCancelRequest, ProviderAuthRequest, ProviderLogoutRequest,
    ProviderProbeRequest, ProviderQueryRequest, ProviderRemoveRequest, ProviderUpsertRequest,
    SendToSessionRequest, SessionBranchBroadcastRequest, SessionBranchCancelRequest,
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
    PromptQueueControl(PromptQueueControlRequest),
    ApprovalDecide(ApprovalDecideRequest),
    SendToSession(SendToSessionRequest),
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

impl InboundCommand {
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
            "prompt.queue.control" => serde_json::from_value(payload)
                .map(Self::PromptQueueControl)
                .map_err(decode),
            "approval.decide" | "approval.decision" => serde_json::from_value(payload)
                .map(Self::ApprovalDecide)
                .map_err(decode),
            "orchestration.send_to_session" | "session.dispatch" => serde_json::from_value(payload)
                .map(Self::SendToSession)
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
