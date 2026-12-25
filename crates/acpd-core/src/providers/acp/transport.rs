//! Bounded streaming NDJSON JSON-RPC 2.0 peer over `tokio` `AsyncRead` / `AsyncWrite`.
//!
//! Preserves strict wire FIFO order between incoming notifications, incoming requests, and EOF,
//! immediately drops large line buffers after parsing, and avoids head-of-line blocking on slow
//! interactive requests (`session/request_permission`, `elicitation/create`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Weak};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, watch, Mutex};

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
    close_tx: watch::Sender<bool>,
}

async fn wait_closed(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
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
        let (close_tx, mut writer_close_rx) = watch::channel(false);
        let mut reader_close_rx = close_tx.subscribe();

        let shared = Arc::new(PeerShared {
            next_id: AtomicI64::new(1),
            closed: AtomicBool::new(false),
            pending: Mutex::new(HashMap::new()),
            outgoing_tx,
            event_tx,
            close_tx,
        });

        // Writer task: holds only a Weak<PeerShared> so it cannot form an Arc reference cycle
        // with PeerShared::outgoing_tx, and exits deterministically on close() or peer drop.
        let writer_shared: Weak<PeerShared> = Arc::downgrade(&shared);
        tokio::spawn(async move {
            loop {
                let maybe_line = tokio::select! {
                    biased;
                    _ = wait_closed(&mut writer_close_rx) => None,
                    msg = outgoing_rx.recv() => msg,
                };
                let Some(mut line) = maybe_line else {
                    break;
                };
                line.push('\n');
                if let Err(err) = writer.write_all(line.as_bytes()).await {
                    if let Some(shared) = writer_shared.upgrade() {
                        let _ = shared.event_tx.try_send(PeerEvent::ProtocolError(format!(
                            "Failed to write ACP line: {err}"
                        )));
                    }
                    break;
                }
                if let Err(err) = writer.flush().await {
                    if let Some(shared) = writer_shared.upgrade() {
                        let _ = shared.event_tx.try_send(PeerEvent::ProtocolError(format!(
                            "Failed to flush ACP stream: {err}"
                        )));
                    }
                    break;
                }
                // Release large outbound buffers immediately.
                drop(line);
            }
            let _ = writer.shutdown().await;
            drop(writer);
        });

        // Reader task: reads NDJSON lines sequentially and dispatches in strict wire FIFO order.
        // Holds only Weak<PeerShared> and exits deterministically on EOF, close(), or peer drop.
        let reader_shared: Weak<PeerShared> = Arc::downgrade(&shared);
        tokio::spawn(async move {
            let mut buf_reader = BufReader::new(reader);
            let mut line_buf = String::new();
            let mut closed_locally = false;
            loop {
                line_buf.clear();
                let read_res = tokio::select! {
                    biased;
                    _ = wait_closed(&mut reader_close_rx) => {
                        closed_locally = true;
                        break;
                    }
                    res = buf_reader.read_line(&mut line_buf) => res,
                };
                match read_res {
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
                        let Some(shared) = reader_shared.upgrade() else {
                            closed_locally = true;
                            break;
                        };
                        handle_incoming_line(&shared, owned).await;
                    }
                    Err(err) => {
                        if let Some(shared) = reader_shared.upgrade() {
                            let _ = shared
                                .event_tx
                                .send(PeerEvent::ProtocolError(format!(
                                    "Incoming ACP stream error: {err}"
                                )))
                                .await;
                        }
                        break;
                    }
                }
            }

            if let Some(shared) = reader_shared.upgrade() {
                shared.closed.store(true, Ordering::SeqCst);
                let _ = shared.close_tx.send(true);
                fail_all_pending(&shared, "ACP connection closed before response arrived.").await;
                if closed_locally {
                    let _ = shared.event_tx.try_send(PeerEvent::Closed);
                } else {
                    let _ = shared.event_tx.send(PeerEvent::Closed).await;
                }
            }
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
            // Re-check closed state under `pending` lock to linearize with `close()` / reader EOF
            // `fail_all_pending()`, preventing an orphaned `PendingCall` from hanging `rx.await`.
            if self.is_closed() {
                return Err(AcpdError::Transport(
                    "Cannot send request on closed ACP peer.".to_string(),
                ));
            }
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

    /// Marks the peer closed, wakes reader/writer tasks to shut down streams, and fails any pending RPC calls.
    pub async fn close(&self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        let _ = self.shared.close_tx.send(true);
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

    #[tokio::test]
    async fn close_and_drop_immediately_shutdown_writer_and_reader_without_arc_cycle() {
        // Explicit close() must wake writer/reader tasks and signal EOF to remote peer.
        let (client_read, _server_write) = tokio::io::duplex(4096);
        let (mut server_read, client_write) = tokio::io::duplex(4096);
        let (peer, _events) = JsonRpcPeer::spawn(client_read, client_write);
        let weak = Arc::downgrade(&peer.shared);

        peer.close().await;
        let mut buf = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::io::AsyncReadExt::read_to_end(&mut server_read, &mut buf),
        )
        .await
        .expect("remote read must observe EOF promptly after peer.close()")
        .expect("read_to_end ok");
        assert!(buf.is_empty());

        drop(peer);
        for _ in 0..32 {
            if weak.strong_count() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(
            weak.strong_count(),
            0,
            "PeerShared must have zero strong references after close() + drop(peer)"
        );

        // Dropping peer without calling close() must also break all references and emit EOF.
        let (client_read2, _server_write2) = tokio::io::duplex(4096);
        let (mut server_read2, client_write2) = tokio::io::duplex(4096);
        let (peer2, _events2) = JsonRpcPeer::spawn(client_read2, client_write2);
        let weak2 = Arc::downgrade(&peer2.shared);
        drop(peer2);

        let mut buf2 = Vec::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tokio::io::AsyncReadExt::read_to_end(&mut server_read2, &mut buf2),
        )
        .await
        .expect("remote read must observe EOF promptly after drop(peer)")
        .expect("read_to_end ok");
        assert_eq!(weak2.strong_count(), 0);
    }

    #[tokio::test]
    async fn concurrent_send_request_and_close_never_hangs_or_leaks_pending() {
        for _ in 0..32 {
            let (client_read, _server_write) = tokio::io::duplex(4096);
            let (_server_read, client_write) = tokio::io::duplex(4096);
            let (peer, _events) = JsonRpcPeer::spawn(client_read, client_write);

            let peer_req = peer.clone();
            let req_task = tokio::spawn(async move {
                peer_req
                    .send_request("session/prompt", Some(json!({"sessionId": "s1"})))
                    .await
            });
            let peer_close = peer.clone();
            let close_task = tokio::spawn(async move {
                peer_close.close().await;
            });

            let (req_res, close_res) =
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    tokio::join!(req_task, close_task)
                })
                .await
                .expect("concurrent send_request + close must never hang");
            close_res.expect("close task ok");
            assert!(
                req_res.expect("req task ok").is_err(),
                "send_request racing close() must return Transport error"
            );
            assert!(
                peer.shared.pending.lock().await.is_empty(),
                "pending RPC map must be empty after close()"
            );
        }
    }
}
