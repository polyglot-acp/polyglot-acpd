//! Minimal bidirectional NDJSON JSON-RPC 2.0 peer for driving an ACP child
//! process over `stdin`/`stdout`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot, Mutex};

/// Bounded outgoing JSON-RPC queue; sized to absorb bursts of host responses.
const OUTGOING_CAP: usize = 128;

/// Bounded inbound event channel from child stdout reader.
const EVENT_CAP: usize = 512;

pub struct RequestResponder {
    id: Value,
    outgoing_tx: mpsc::Sender<String>,
    replied: bool,
}

impl RequestResponder {
    pub async fn reply_result(mut self, result: Value) -> Result<(), String> {
        self.replied = true;
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": self.id,
            "result": result,
        }))
        .map_err(|e| e.to_string())?;
        self.outgoing_tx
            .send(line)
            .await
            .map_err(|_| "acp child stdin closed".to_string())
    }

    pub async fn reply_error(mut self, code: i64, message: &str) -> Result<(), String> {
        self.replied = true;
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": self.id,
            "error": { "code": code, "message": message },
        }))
        .map_err(|e| e.to_string())?;
        self.outgoing_tx
            .send(line)
            .await
            .map_err(|_| "acp child stdin closed".to_string())
    }
}

impl Drop for RequestResponder {
    fn drop(&mut self) {
        if !self.replied {
            let line = json!({
                "jsonrpc": "2.0",
                "id": self.id,
                "error": { "code": -32000, "message": "Request cancelled or host exited." },
            })
            .to_string();
            let _ = self.outgoing_tx.try_send(line);
        }
    }
}

pub enum AcpEvent {
    Notification {
        method: String,
        params: Option<Value>,
    },
    IncomingRequest {
        method: String,
        params: Option<Value>,
        responder: RequestResponder,
    },
    Closed,
}

type PendingCalls = Arc<Mutex<HashMap<i64, oneshot::Sender<Result<Value, String>>>>>;

#[derive(Clone)]
pub struct AcpPeer {
    next_id: Arc<AtomicI64>,
    pending: PendingCalls,
    outgoing_tx: mpsc::Sender<String>,
}

impl AcpPeer {
    pub fn spawn<R, W>(reader: R, mut writer: W) -> (Self, mpsc::Receiver<AcpEvent>)
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let (outgoing_tx, mut outgoing_rx) = mpsc::channel::<String>(OUTGOING_CAP);
        let (event_tx, event_rx) = mpsc::channel::<AcpEvent>(EVENT_CAP);
        let pending: PendingCalls = Arc::new(Mutex::new(HashMap::new()));

        tokio::spawn(async move {
            while let Some(mut line) = outgoing_rx.recv().await {
                line.push('\n');
                if writer.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                if writer.flush().await.is_err() {
                    break;
                }
            }
        });

        let pending_reader = Arc::clone(&pending);
        let outgoing_for_req = outgoing_tx.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(reader).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                let Some(obj) = val.as_object() else {
                    continue;
                };

                let has_method = obj.get("method").and_then(Value::as_str);
                let has_id = obj.get("id");

                match (has_method, has_id) {
                    (Some(method), Some(id)) if !id.is_null() => {
                        let responder = RequestResponder {
                            id: id.clone(),
                            outgoing_tx: outgoing_for_req.clone(),
                            replied: false,
                        };
                        let _ = event_tx
                            .send(AcpEvent::IncomingRequest {
                                method: method.to_string(),
                                params: obj.get("params").cloned(),
                                responder,
                            })
                            .await;
                    }
                    (Some(method), _) => {
                        let _ = event_tx
                            .send(AcpEvent::Notification {
                                method: method.to_string(),
                                params: obj.get("params").cloned(),
                            })
                            .await;
                    }
                    (None, Some(id)) => {
                        if let Some(num_id) = id.as_i64() {
                            if let Some(tx) = pending_reader.lock().await.remove(&num_id) {
                                if let Some(err) = obj.get("error") {
                                    let _ = tx.send(Err(err.to_string()));
                                } else {
                                    let _ = tx.send(Ok(
                                        obj.get("result").cloned().unwrap_or(Value::Null),
                                    ));
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }

            let mut map = pending_reader.lock().await;
            for (_, tx) in map.drain() {
                let _ = tx.send(Err("acp child closed".to_string()));
            }
            let _ = event_tx.send(AcpEvent::Closed).await;
        });

        (
            Self {
                next_id: Arc::new(AtomicI64::new(1)),
                pending,
                outgoing_tx,
            },
            event_rx,
        )
    }

    pub async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);

        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .map_err(|e| e.to_string())?;

        if self.outgoing_tx.send(line).await.is_err() {
            self.pending.lock().await.remove(&id);
            return Err("acp child stdin closed".to_string());
        }

        rx.await.map_err(|_| "acp child dropped pending call".to_string())?
    }

    pub async fn notify(&self, method: &str, params: Value) -> Result<(), String> {
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
        .map_err(|e| e.to_string())?;
        self.outgoing_tx
            .send(line)
            .await
            .map_err(|_| "acp child stdin closed".to_string())
    }
}
