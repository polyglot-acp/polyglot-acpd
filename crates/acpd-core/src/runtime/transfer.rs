//! Cross-node chunked file transfer handlers (`node.file.transfer.{init,chunk,commit,abort}`).

use std::collections::BTreeMap;

use serde_json::json;

use crate::hub::{
    NodeFileTransferAbortRequest, NodeFileTransferChunkRequest, NodeFileTransferCommitRequest,
    NodeFileTransferInitRequest,
};

use super::AcpdEngine;

impl AcpdEngine {
    pub(super) fn handle_node_file_transfer_init(
        &self,
        corr_id: String,
        req: NodeFileTransferInitRequest,
    ) {
        match self.inner.transfers.init(&req) {
            Ok(outcome) => {
                let mut extra = BTreeMap::new();
                extra.insert("transferId".to_string(), json!(outcome.transfer_id));
                extra.insert("transport".to_string(), json!(outcome.transport));
                extra.insert("chunkSize".to_string(), json!(outcome.chunk_size));
                extra.insert("maxBytes".to_string(), json!(outcome.max_bytes));
                extra.insert("resumeOffset".to_string(), json!(outcome.resume_offset));
                extra.insert(
                    "alreadyCommitted".to_string(),
                    json!(outcome.already_committed),
                );
                if let Some(file) = outcome.file {
                    extra.insert("file".to_string(), json!(file));
                }
                self.emit_ack_extra(corr_id, Some("transfer_ready".to_string()), None, extra);
            }
            Err(err) => self.emit_error(corr_id, err.code, err.message),
        }
    }

    pub(super) fn handle_node_file_transfer_chunk(
        &self,
        corr_id: String,
        req: NodeFileTransferChunkRequest,
    ) {
        match self.inner.transfers.write_chunk(&req) {
            Ok(outcome) => {
                let mut extra = BTreeMap::new();
                extra.insert("transferId".to_string(), json!(outcome.transfer_id));
                extra.insert("receivedOffset".to_string(), json!(outcome.received_offset));
                extra.insert("byteSize".to_string(), json!(outcome.byte_size));
                self.emit_ack_extra(corr_id, Some("chunk_received".to_string()), None, extra);
            }
            Err(err) => self.emit_error(corr_id, err.code, err.message),
        }
    }

    pub(super) fn handle_node_file_transfer_commit(
        &self,
        corr_id: String,
        req: NodeFileTransferCommitRequest,
    ) {
        match self.inner.transfers.commit(&req) {
            Ok(file) => {
                let mut extra = BTreeMap::new();
                extra.insert("transferId".to_string(), json!(file.transfer_id));
                extra.insert("file".to_string(), json!(file));
                self.emit_ack_extra(corr_id, Some("transfer_committed".to_string()), None, extra);
            }
            Err(err) => self.emit_error(corr_id, err.code, err.message),
        }
    }

    pub(super) fn handle_node_file_transfer_abort(
        &self,
        corr_id: String,
        req: NodeFileTransferAbortRequest,
    ) {
        match self.inner.transfers.abort(&req) {
            Ok(aborted) => {
                let mut extra = BTreeMap::new();
                extra.insert("transferId".to_string(), json!(req.transfer_id));
                extra.insert("aborted".to_string(), json!(aborted));
                self.emit_ack_extra(corr_id, Some("transfer_aborted".to_string()), None, extra);
            }
            Err(err) => self.emit_error(corr_id, err.code, err.message),
        }
    }
}
