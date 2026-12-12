//! Bounded streaming NDJSON JSON-RPC 2.0 peer over `tokio` `AsyncRead` / `AsyncWrite`.
//!
//! Preserves strict wire FIFO order between incoming notifications, incoming requests, and EOF,
//! immediately drops large line buffers after parsing, and avoids head-of-line blocking on slow
//! interactive requests (`session/request_permission`, `elicitation/create`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, Mutex};

use crate::acp::{error_codes, JsonRpcError, JsonRpcFrame, JsonRpcId};
use crate::error::{AcpdError, Result};

const OUTGOING_CHANNEL_CAPACITY: usize = 256;
const EVENT_CHANNEL_CAPACITY: usize = 512;

/// Direction of a logged NDJSON wire line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireDirection {
    Incoming,
    Outgoing,
}

/// Raw NDJSON wire frame captured for diagnostics/Log tabs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WireLogEvent {
    pub timestamp: String,
    pub direction: WireDirection,
    pub raw_line: String,
}

/// One-shot responder for an incoming JSON-RPC request from the remote agent.
pub struct RequestResponder {
    id: JsonRpcId,
    outgoing_tx: mpsc::Sender<String>,
    event_tx: mpsc::Sender<PeerEvent>,
    replied: bool,
}

impl RequestResponder {
    /// Replies to the agent with a JSON-RPC `result` object.
    pub async fn reply_result(mut self, result: Value) -> Result<()> {
        self.replied = true;
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": self.id,
            "result": result,
        }))?;
        let _ = self.event_tx.try_send(PeerEvent::WireLog(WireLogEvent {
            timestamp: crate::now_rfc3339(),
            direction: WireDirection::Outgoing,
            raw_line: line.clone(),
        }));
        self.outgoing_tx
            .send(line)
            .await
            .map_err(|_| AcpdError::Transport("outgoing channel closed".to_string()))
    }

    /// Replies to the agent with a structured JSON-RPC `error` object.
    pub async fn reply_error(mut self, error: JsonRpcError) -> Result<()> {
        self.replied = true;
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": self.id,
            "error": error,
        }))?;
        let _ = self.event_tx.try_send(PeerEvent::WireLog(WireLogEvent {
            timestamp: crate::now_rfc3339(),
            direction: WireDirection::Outgoing,
            raw_line: line.clone(),
        }));
        self.outgoing_tx
            .send(line)
            .await
            .map_err(|_| AcpdError::Transport("outgoing channel closed".to_string()))
    }
}

impl Drop for RequestResponder {
    fn drop(&mut self) {
        if !self.replied {
            let line = serde_json::to_string(&json!({
                "jsonrpc": "2.0",
                "id": self.id,
                "error": {
                    "code": error_codes::INTERNAL_ERROR,
                    "message": "Client dropped incoming request without responding.",
                }
            }));
            if let Ok(line) = line {
                let _ = self.outgoing_tx.try_send(line);
            }
        }
    }
}

/// Incoming JSON-RPC request sent by the agent to the client (`method` + `id`).
pub struct IncomingRequest {
    pub id: JsonRpcId,
    pub method: String,
    pub params: Option<Value>,
    pub responder: RequestResponder,
}

/// Events emitted by [`JsonRpcPeer`] in strict inbound FIFO order.
pub enum PeerEvent {
    Notification {
        method: String,
        params: Option<Value>,
    },
    IncomingRequest(IncomingRequest),
    WireLog(WireLogEvent),
    ProtocolError(String),
    Closed,
}

struct PendingCall {
    method: String,
    tx: oneshot::Sender<Result<Value>>,
}

struct PeerShared {
    next_id: AtomicI64,
    closed: AtomicBool,
    pending: Mutex<HashMap<JsonRpcId, PendingCall>>,
    outgoing_tx: mpsc::Sender<String>,
    event_tx: mpsc::Sender<PeerEvent>,
}

/// Bidirectional NDJSON JSON-RPC 2.0 peer.
#[derive(Clone)]
pub struct JsonRpcPeer {
    shared: Arc<PeerShared>,
}

impl JsonRpcPeer {
    /// Spawns background reader and writer tasks over `reader` and `writer`, returning the peer
    /// handle and the bounded FIFO [`PeerEvent`] receiver.
    pub fn spawn<R, W>(reader: R, mut writer: W) -> (Self, mpsc::Receiver<PeerEvent>)
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (outgoing_tx, mut outgoing_rx) = mpsc::channel::<String>(OUTGOING_CHANNEL_CAPACITY);
        let (event_tx, event_rx) = mpsc::channel::<PeerEvent>(EVENT_CHANNEL_CAPACITY);

        let shared = Arc::new(PeerShared {
            next_id: AtomicI64::new(1),
            closed: AtomicBool::new(false),
            pending: Mutex::new(HashMap::new()),
            outgoing_tx,
            event_tx,
        });

        // Writer task: drains bounded outgoing lines and appends '\n'.
        let writer_shared = Arc::clone(&shared);
        tokio::spawn(async move {
            while let Some(mut line) = outgoing_rx.recv().await {
                line.push('\n');
                if let Err(err) = writer.write_all(line.as_bytes()).await {
                    let _ = writer_shared
                        .event_tx
                        .try_send(PeerEvent::ProtocolError(format!(
                            "Failed to write ACP line: {err}"
                        )));
                    break;
                }
                if let Err(err) = writer.flush().await {
                    let _ = writer_shared
                        .event_tx
                        .try_send(PeerEvent::ProtocolError(format!(
                            "Failed to flush ACP stream: {err}"
                        )));
                    break;
                }
                // Release large outbound buffers immediately.
                drop(line);
            }
            let _ = writer.shutdown().await;
        });

        // Reader task: reads NDJSON lines sequentially and dispatches in strict wire FIFO order.
        let reader_shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let mut buf_reader = BufReader::new(reader);
            let mut line_buf = String::new();
            loop {
                line_buf.clear();
                match buf_reader.read_line(&mut line_buf).await {
                    Ok(0) => break,
                    Ok(_) => {
                        let trimmed = line_buf.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        let owned = trimmed.to_string();
                        // Shrink line_buf if a multi-MB tool output just passed through.
                        if line_buf.capacity() > 64 * 1024 {
                            line_buf = String::new();
                        }
                        handle_incoming_line(&reader_shared, owned).await;
                    }
                    Err(err) => {
                        let _ = reader_shared
                            .event_tx
                            .send(PeerEvent::ProtocolError(format!(
                                "Incoming ACP stream error: {err}"
                            )))
                            .await;
                        break;
                    }
                }
            }

            reader_shared.closed.store(true, Ordering::SeqCst);
            fail_all_pending(
                &reader_shared,
                "ACP connection closed before response arrived.",
            )
            .await;
            let _ = reader_shared.event_tx.send(PeerEvent::Closed).await;
        });

        (Self { shared }, event_rx)
    }

    /// Returns `true` if the underlying stream has closed.
    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::SeqCst)
    }

    /// Sends a JSON-RPC request and awaits the correlated `result` payload.
    pub async fn send_request(&self, method: &str, params: Option<Value>) -> Result<Value> {
        if self.is_closed() {
            return Err(AcpdError::Transport(
                "Cannot send request on closed ACP peer.".to_string(),
            ));
        }

        let id = JsonRpcId::Int(self.shared.next_id.fetch_add(1, Ordering::Relaxed));
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.shared.pending.lock().await;
            pending.insert(
                id.clone(),
                PendingCall {
                    method: method.to_string(),
                    tx,
                },
            );
        }

        let frame = match params {
            Some(p) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
                "params": p,
            }),
            None => json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": method,
            }),
        };

        let line = serde_json::to_string(&frame)?;
        let _ = self
            .shared
            .event_tx
            .try_send(PeerEvent::WireLog(WireLogEvent {
                timestamp: crate::now_rfc3339(),
                direction: WireDirection::Outgoing,
                raw_line: line.clone(),
            }));

        if self.shared.outgoing_tx.send(line).await.is_err() {
            let mut pending = self.shared.pending.lock().await;
            pending.remove(&id);
            return Err(AcpdError::Transport(
                "Failed to enqueue ACP request: transport closed.".to_string(),
            ));
        }

        match rx.await {
            Ok(result) => result,
            Err(_) => Err(AcpdError::Transport(
                "ACP request cancelled before response arrived.".to_string(),
            )),
        }
    }

    /// Sends a fire-and-forget JSON-RPC notification.
    pub async fn send_notification(&self, method: &str, params: Option<Value>) -> Result<()> {
        if self.is_closed() {
            return Err(AcpdError::Transport(
                "Cannot send notification on closed ACP peer.".to_string(),
            ));
        }
        let frame = match params {
            Some(p) => json!({
                "jsonrpc": "2.0",
                "method": method,
                "params": p,
            }),
            None => json!({
                "jsonrpc": "2.0",
                "method": method,
            }),
        };
        let line = serde_json::to_string(&frame)?;
        let _ = self
            .shared
            .event_tx
            .try_send(PeerEvent::WireLog(WireLogEvent {
                timestamp: crate::now_rfc3339(),
                direction: WireDirection::Outgoing,
                raw_line: line.clone(),
            }));
        self.shared
            .outgoing_tx
            .send(line)
            .await
            .map_err(|_| AcpdError::Transport("outgoing channel closed".to_string()))
    }

    /// Sends a raw JSON-RPC response for an incoming request ID (used by FFI bridge).
    pub async fn send_raw_response(
        &self,
        id: JsonRpcId,
        result: Option<Value>,
        error: Option<JsonRpcError>,
    ) -> Result<()> {
        if self.is_closed() {
            return Err(AcpdError::Transport(
                "Cannot send response on closed ACP peer.".to_string(),
            ));
        }
        let frame = if let Some(err) = error {
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": err,
            })
        } else {
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": result.unwrap_or_else(|| json!({})),
            })
        };
        let line = serde_json::to_string(&frame)?;
        let _ = self
            .shared
            .event_tx
            .try_send(PeerEvent::WireLog(WireLogEvent {
                timestamp: crate::now_rfc3339(),
                direction: WireDirection::Outgoing,
                raw_line: line.clone(),
            }));
        self.shared
            .outgoing_tx
            .send(line)
            .await
            .map_err(|_| AcpdError::Transport("outgoing channel closed".to_string()))
    }

    /// Marks the peer closed and fails any pending RPC calls.
    pub async fn close(&self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        fail_all_pending(&self.shared, "ACP peer closed while request was pending.").await;
    }
}

async fn handle_incoming_line(shared: &Arc<PeerShared>, raw_line: String) {
    let _ = shared.event_tx.try_send(PeerEvent::WireLog(WireLogEvent {
        timestamp: crate::now_rfc3339(),
        direction: WireDirection::Incoming,
        raw_line: raw_line.clone(),
    }));

    let frame: JsonRpcFrame = match serde_json::from_str(&raw_line) {
        Ok(f) => f,
        Err(err) => {
            let _ = shared
                .event_tx
                .send(PeerEvent::ProtocolError(format!(
                    "Malformed JSON-RPC frame: {err}"
                )))
                .await;
            return;
        }
    };

    if frame.is_request() {
        let id = frame.id.expect("request has id");
        let method = frame.method.expect("request has method");
        let responder = RequestResponder {
            id: id.clone(),
            outgoing_tx: shared.outgoing_tx.clone(),
            event_tx: shared.event_tx.clone(),
            replied: false,
        };
        let _ = shared
            .event_tx
            .send(PeerEvent::IncomingRequest(IncomingRequest {
                id,
                method,
                params: frame.params,
                responder,
            }))
            .await;
        return;
    }

    if frame.is_notification() {
        let method = frame.method.expect("notification has method");
        let _ = shared
            .event_tx
            .send(PeerEvent::Notification {
                method,
                params: frame.params,
            })
            .await;
        return;
    }

    if frame.is_response() {
        let id = frame.id.expect("response has id");
        let pending = {
            let mut map = shared.pending.lock().await;
            map.remove(&id)
        };
        let Some(call) = pending else {
            let _ = shared
                .event_tx
                .send(PeerEvent::ProtocolError(format!(
                    "Received response for unknown request id {id:?}"
                )))
                .await;
            return;
        };
        if let Some(err) = frame.error {
            let _ = call.tx.send(Err(AcpdError::Rpc {
                method: call.method,
                code: err.code,
                message: err.message,
                data: err.data,
            }));
        } else {
            let _ = call.tx.send(Ok(frame.result.unwrap_or_else(|| json!({}))));
        }
        return;
    }

    let _ = shared
        .event_tx
        .send(PeerEvent::ProtocolError(
            "Received JSON-RPC object without method or id.".to_string(),
        ))
        .await;
}

async fn fail_all_pending(shared: &Arc<PeerShared>, reason: &str) {
    let drained: Vec<PendingCall> = {
        let mut map = shared.pending.lock().await;
        map.drain().map(|(_, v)| v).collect()
    };
    for call in drained {
        let _ = call.tx.send(Err(AcpdError::Transport(reason.to_string())));
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    use super::*;

    #[tokio::test]
    async fn roundtrips_requests_notifications_and_incoming_requests() {
        let (client_read, mut server_write) = tokio::io::duplex(8192);
        let (server_read, client_write) = tokio::io::duplex(8192);

        let (peer, mut events) = JsonRpcPeer::spawn(client_read, client_write);

        // Mock agent server loop.
        let server_task = tokio::spawn(async move {
            let mut reader = BufReader::new(server_read);
            let mut line = String::new();
            reader.read_line(&mut line).await.expect("read req");
            let req: JsonRpcFrame = serde_json::from_str(line.trim()).expect("parse req");
            assert_eq!(req.method.as_deref(), Some("initialize"));

            // Emit notification, incoming request, and response.
            server_write
                .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"session/update\",\"params\":{\"sessionId\":\"s1\",\"update\":{\"sessionUpdate\":\"agent_message_chunk\",\"content\":{\"type\":\"text\",\"text\":\"hi\"}}}}\n")
                .await
                .unwrap();
            server_write
                .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":99,\"method\":\"session/request_permission\",\"params\":{\"sessionId\":\"s1\",\"options\":[]}}\n")
                .await
                .unwrap();
            let resp = json!({"jsonrpc": "2.0", "id": req.id, "result": {"protocolVersion": 1}});
            server_write
                .write_all(format!("{resp}\n").as_bytes())
                .await
                .unwrap();
            server_write.flush().await.unwrap();

            // Read permission response from client.
            line.clear();
            reader.read_line(&mut line).await.expect("read perm resp");
            let perm_resp: JsonRpcFrame =
                serde_json::from_str(line.trim()).expect("parse perm resp");
            assert_eq!(perm_resp.id, Some(JsonRpcId::Int(99)));
            assert_eq!(perm_resp.result.unwrap()["outcome"]["outcome"], "selected");
        });

        let init_res = peer
            .send_request("initialize", Some(json!({"protocolVersion": 1})))
            .await
            .expect("initialize ok");
        assert_eq!(init_res["protocolVersion"], 1);

        let mut saw_notification = false;
        let mut saw_incoming = false;
        while let Some(ev) = events.recv().await {
            match ev {
                PeerEvent::Notification { method, .. } => {
                    assert_eq!(method, "session/update");
                    saw_notification = true;
                }
                PeerEvent::IncomingRequest(req) => {
                    assert_eq!(req.method, "session/request_permission");
                    req.responder
                        .reply_result(
                            json!({"outcome": {"outcome": "selected", "optionId": "allow"}}),
                        )
                        .await
                        .unwrap();
                    saw_incoming = true;
                    break;
                }
                _ => {}
            }
        }
        assert!(saw_notification);
        assert!(saw_incoming);
        server_task.await.unwrap();
    }
}
