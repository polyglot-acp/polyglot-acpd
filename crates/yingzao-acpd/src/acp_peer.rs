//! Strictly single-FIFO bidirectional NDJSON JSON-RPC 2.0 peer for driving an
//! ACP child process over OS pipe handles.
//!
//! All inbound messages from child stdout — notifications, incoming requests,
//! RPC responses, and EOF — are delivered in exact wire order through ONE
//! bounded FIFO channel, eliminating last-delta vs prompt-completion races.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use serde_json::{json, Value};
use tokio::sync::mpsc;

/// Bounded outgoing JSON-RPC queue for requests/notifications/responses to child.
const OUTGOING_CAP: usize = 128;

/// Bounded single-FIFO inbound event queue from child stdout.
const EVENT_CAP: usize = 512;

/// Retained stdout line buffer cap (64 KiB) so a single oversized JSON-RPC
/// tool-output line does not pin megabytes of heap memory for the session lifetime.
const LINE_BUF_SHRINK_THRESHOLD_BYTES: usize = 64 * 1024;

/// Hard single-line memory cap (16 MiB) on child NDJSON stdout so a runaway
/// newline-free output stream terminates the peer link cleanly instead of OOMing.
const MAX_ACP_LINE_BYTES: usize = 16 * 1024 * 1024;

pub struct RequestResponder {
    id: Value,
    outgoing_tx: mpsc::Sender<String>,
    replied: bool,
}

impl RequestResponder {
    pub fn reply_result(mut self, result: Value) -> Result<(), String> {
        self.replied = true;
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": self.id,
            "result": result,
        }))
        .map_err(|e| e.to_string())?;
        self.outgoing_tx
            .try_send(line)
            .map_err(|_| "acp child stdin queue full or closed".to_string())
    }

    pub fn reply_error(mut self, code: i64, message: &str) -> Result<(), String> {
        self.replied = true;
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": self.id,
            "error": { "code": code, "message": message },
        }))
        .map_err(|e| e.to_string())?;
        self.outgoing_tx
            .try_send(line)
            .map_err(|_| "acp child stdin queue full or closed".to_string())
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

/// All inbound child stdout frames in exact wire FIFO order.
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
    Response {
        id: i64,
        result: Result<Value, String>,
    },
    Closed,
}

#[derive(Clone)]
pub struct AcpPeer {
    next_id: Arc<AtomicI64>,
    outgoing_tx: mpsc::Sender<String>,
}

impl AcpPeer {
    pub fn spawn(stdout_file: File, mut stdin_file: File) -> (Self, mpsc::Receiver<AcpEvent>) {
        let (outgoing_tx, mut outgoing_rx) = mpsc::channel::<String>(OUTGOING_CAP);
        let (event_tx, event_rx) = mpsc::channel::<AcpEvent>(EVENT_CAP);
        let closed_emitted = Arc::new(AtomicBool::new(false));

        // Blocking writer thread over anonymous child stdin pipe; write failure
        // notifies the engine via AcpEvent::Closed so dead children never stay Ready.
        let writer_event_tx = event_tx.clone();
        let writer_closed = Arc::clone(&closed_emitted);
        std::thread::spawn(move || {
            while let Some(mut line) = outgoing_rx.blocking_recv() {
                line.push('\n');
                if stdin_file.write_all(line.as_bytes()).is_err() || stdin_file.flush().is_err() {
                    if !writer_closed.swap(true, Ordering::AcqRel) {
                        let _ = writer_event_tx.blocking_send(AcpEvent::Closed);
                    }
                    break;
                }
            }
        });

        // Single-FIFO blocking reader thread over child stdout pipe.
        let outgoing_for_req = outgoing_tx.clone();
        let reader_closed = Arc::clone(&closed_emitted);
        std::thread::spawn(move || {
            let mut reader = BufReader::new(stdout_file);
            let mut raw_line = Vec::<u8>::new();
            loop {
                raw_line.clear();
                match reader
                    .by_ref()
                    .take(MAX_ACP_LINE_BYTES as u64 + 1)
                    .read_until(b'\n', &mut raw_line)
                {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                if raw_line.len() > MAX_ACP_LINE_BYTES {
                    // Runaway newline-free stdout exceeds single-line memory budget -> close peer.
                    break;
                }
                let parsed = std::str::from_utf8(&raw_line)
                    .ok()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .and_then(|s| serde_json::from_str::<Value>(s).ok());
                if raw_line.capacity() > LINE_BUF_SHRINK_THRESHOLD_BYTES {
                    raw_line.clear();
                    raw_line.shrink_to(LINE_BUF_SHRINK_THRESHOLD_BYTES);
                }
                let Some(val) = parsed else {
                    continue;
                };
                let Some(obj) = val.as_object() else {
                    continue;
                };

                let has_method = obj.get("method").and_then(Value::as_str);
                let has_id = obj.get("id");

                let event = match (has_method, has_id) {
                    (Some(method), Some(id)) if !id.is_null() => Some(AcpEvent::IncomingRequest {
                        method: method.to_string(),
                        params: obj.get("params").cloned(),
                        responder: RequestResponder {
                            id: id.clone(),
                            outgoing_tx: outgoing_for_req.clone(),
                            replied: false,
                        },
                    }),
                    (Some(method), _) => Some(AcpEvent::Notification {
                        method: method.to_string(),
                        params: obj.get("params").cloned(),
                    }),
                    (None, Some(id)) => id.as_i64().map(|num_id| {
                        let result = if let Some(err) = obj.get("error") {
                            Err(err.to_string())
                        } else {
                            Ok(obj.get("result").cloned().unwrap_or(Value::Null))
                        };
                        AcpEvent::Response { id: num_id, result }
                    }),
                    _ => None,
                };

                if let Some(ev) = event {
                    if event_tx.blocking_send(ev).is_err() {
                        return;
                    }
                }
            }
            if !reader_closed.swap(true, Ordering::AcqRel) {
                let _ = event_tx.blocking_send(AcpEvent::Closed);
            }
        });

        (
            Self {
                next_id: Arc::new(AtomicI64::new(1)),
                outgoing_tx,
            },
            event_rx,
        )
    }

    /// Sends a JSON-RPC request non-blockingly and returns its correlation `id`;
    /// the matching `AcpEvent::Response` arrives on the single FIFO event channel.
    /// Uses `try_send` so a stalled child stdin pipe can never deadlock the engine loop.
    pub fn send_request(&self, method: &str, params: Value) -> Result<i64, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .map_err(|e| e.to_string())?;
        self.outgoing_tx
            .try_send(line)
            .map_err(|_| "acp child stdin queue full or closed".to_string())?;
        Ok(id)
    }

    /// Sends a JSON-RPC notification non-blockingly so a stalled child stdin pipe
    /// can never deadlock the engine loop.
    pub fn notify(&self, method: &str, params: Value) -> Result<(), String> {
        let line = serde_json::to_string(&json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
        .map_err(|e| e.to_string())?;
        self.outgoing_tx
            .try_send(line)
            .map_err(|_| "acp child stdin queue full or closed".to_string())
    }
}
