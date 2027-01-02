use serde::Serialize;
use serde_json::{Map, Value};
use thiserror::Error;

/// Current wire protocol major version. Breaking wire changes bump this integer
/// rather than carrying multi-version compatibility parsers.
pub const ENVELOPE_PROTOCOL_VERSION: u16 = 1;

/// Exact JavaScript `Number.MAX_SAFE_INTEGER` (`2^53 - 1`), enforced across all
/// wire integer fields so future Web clients never lose precision.
pub const MAX_SAFE_JS_INT: u64 = 9_007_199_254_740_991;

/// Unified single-frame size cap (1 MiB) shared across local FFI, stdio pipes,
/// and future Relay WebSocket links. Payloads exceeding this budget must be
/// persisted as artifacts and referenced by `artifact_id` before ledger write
/// or transmission.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 1024 * 1024;

/// Maximum UTF-8 JSON header size (64 KiB) to prevent malformed length prefixes
/// from triggering large JSON decoding allocations.
pub const MAX_HEADER_BYTES: usize = 64 * 1024;

/// Byte length of each big-endian `u32` framing prefix (`frame_remaining_len`
/// and `header_len`).
pub const FRAME_U32_BYTES: usize = 4;

/// Wire envelope categories recognized by ACPd, Core, and future Relay/Server.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub enum EnvelopeKind {
    #[serde(rename = "cmd")]
    Cmd,
    #[serde(rename = "evt.fact")]
    EvtFact,
    #[serde(rename = "evt.live")]
    EvtLive,
    #[serde(rename = "turn.started")]
    TurnStarted,
    #[serde(rename = "turn.ended")]
    TurnEnded,
    #[serde(rename = "hook.opened")]
    HookOpened,
    #[serde(rename = "hook.closed")]
    HookClosed,
    #[serde(rename = "bg.drained")]
    BgDrained,
    #[serde(rename = "resume.updated")]
    ResumeUpdated,
    #[serde(rename = "engine.ack")]
    EngineAck,
    #[serde(rename = "ledger.ack")]
    LedgerAck,
    #[serde(rename = "gap")]
    Gap,
}

impl EnvelopeKind {
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::Cmd => "cmd",
            Self::EvtFact => "evt.fact",
            Self::EvtLive => "evt.live",
            Self::TurnStarted => "turn.started",
            Self::TurnEnded => "turn.ended",
            Self::HookOpened => "hook.opened",
            Self::HookClosed => "hook.closed",
            Self::BgDrained => "bg.drained",
            Self::ResumeUpdated => "resume.updated",
            Self::EngineAck => "engine.ack",
            Self::LedgerAck => "ledger.ack",
            Self::Gap => "gap",
        }
    }

    pub fn from_wire(value: &str) -> Result<Self, EnvelopeError> {
        match value {
            "cmd" => Ok(Self::Cmd),
            "evt.fact" => Ok(Self::EvtFact),
            "evt.live" => Ok(Self::EvtLive),
            "turn.started" => Ok(Self::TurnStarted),
            "turn.ended" => Ok(Self::TurnEnded),
            "hook.opened" => Ok(Self::HookOpened),
            "hook.closed" => Ok(Self::HookClosed),
            "bg.drained" => Ok(Self::BgDrained),
            "resume.updated" => Ok(Self::ResumeUpdated),
            "engine.ack" => Ok(Self::EngineAck),
            "ledger.ack" => Ok(Self::LedgerAck),
            "gap" => Ok(Self::Gap),
            _ => Err(EnvelopeError::Format(format!(
                "unknown envelope kind: \"{value}\""
            ))),
        }
    }

    pub const fn is_durable_ledger_kind(self) -> bool {
        !matches!(self, Self::EvtLive | Self::EngineAck | Self::LedgerAck)
    }

    pub const fn is_ack(self) -> bool {
        matches!(self, Self::EngineAck | Self::LedgerAck)
    }
}

/// Terminal outcome carried on `turn.ended` envelopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalStatus {
    Completed,
    Cancelled,
    Failed,
    Unknown,
}

impl TerminalStatus {
    pub fn from_wire(value: &str) -> Result<Self, EnvelopeError> {
        match value {
            "completed" => Ok(Self::Completed),
            "cancelled" => Ok(Self::Cancelled),
            "failed" => Ok(Self::Failed),
            "unknown" => Ok(Self::Unknown),
            _ => Err(EnvelopeError::Format(format!(
                "unknown terminal status: \"{value}\""
            ))),
        }
    }
}

/// Reverse-interaction hook category carried on `hook.*` and `hook.resolve`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HookKind {
    Approval,
    Question,
}

impl HookKind {
    pub fn from_wire(value: &str) -> Result<Self, EnvelopeError> {
        match value {
            "approval" => Ok(Self::Approval),
            "question" => Ok(Self::Question),
            _ => Err(EnvelopeError::Format(format!(
                "unknown hook_kind: \"{value}\""
            ))),
        }
    }
}

/// Errors produced when validating, encoding, or decoding `v2.1` envelopes.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum EnvelopeError {
    #[error("envelope format error: {0}")]
    Format(String),

    #[error("envelope too large ({actual_bytes} > {max_bytes}): {message}")]
    TooLarge {
        actual_bytes: usize,
        max_bytes: usize,
        message: String,
    },
}

/// Metadata header of a `v2.1` Polyglot Yingzao binary-framed envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EnvelopeHeader {
    pub v: u16,
    pub kind: EnvelopeKind,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub event_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub req_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub src_node: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dst_node: Option<String>,
    pub session_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledger_gen: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ledger_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exec_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub boot_epoch: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub live_no: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gap_from: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gap_to: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ack_ledger_seq: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminal: Option<TerminalStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bg_open: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hook_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hook_kind: Option<HookKind>,
    pub ts_ms: i64,
}

impl EnvelopeHeader {
    /// Creates a minimal header skeleton with protocol version 1.
    pub fn new(kind: EnvelopeKind, session_id: impl Into<String>, ts_ms: i64) -> Self {
        Self {
            v: ENVELOPE_PROTOCOL_VERSION,
            kind,
            event_type: None,
            req_id: None,
            src_node: None,
            dst_node: None,
            session_id: session_id.into(),
            ledger_gen: None,
            ledger_seq: None,
            turn_id: None,
            exec_id: None,
            boot_epoch: None,
            seq: None,
            live_no: None,
            gap_from: None,
            gap_to: None,
            ack_seq: None,
            ack_ledger_seq: None,
            terminal: None,
            bg_open: None,
            hook_id: None,
            hook_kind: None,
            ts_ms,
        }
    }

    /// Strictly parses a UTF-8 JSON header string, requiring a top-level JSON
    /// object, known `v1` keys only, and string representations for enum fields
    /// (blocking Serde's default positional-array and externally-tagged enum
    /// representations so Rust and Dart share the exact same acceptance set).
    pub fn from_json_str(raw: &str) -> Result<Self, EnvelopeError> {
        let value: Value = serde_json::from_str(raw)
            .map_err(|e| EnvelopeError::Format(format!("malformed JSON header: {e}")))?;
        let Some(map) = value.as_object() else {
            return Err(EnvelopeError::Format(
                "envelope header must be a JSON object".to_string(),
            ));
        };
        Self::from_json_object(map)
    }

    fn from_json_object(map: &Map<String, Value>) -> Result<Self, EnvelopeError> {
        for key in map.keys() {
            if !is_known_header_key(key) {
                return Err(EnvelopeError::Format(format!(
                    "unknown envelope header field: \"{key}\""
                )));
            }
        }

        let v_u64 = require_u64(map, "v")?;
        let v = u16::try_from(v_u64)
            .map_err(|_| EnvelopeError::Format(format!("v out of u16 range: {v_u64}")))?;
        let kind = EnvelopeKind::from_wire(&require_string(map, "kind")?)?;
        let session_id = require_string(map, "session_id")?;
        let ts_ms = require_i64(map, "ts_ms")?;
        let terminal = match optional_string(map, "terminal")? {
            Some(s) => Some(TerminalStatus::from_wire(&s)?),
            None => None,
        };
        let hook_kind = match optional_string(map, "hook_kind")? {
            Some(s) => Some(HookKind::from_wire(&s)?),
            None => None,
        };

        let header = Self {
            v,
            kind,
            event_type: optional_string(map, "type")?,
            req_id: optional_string(map, "req_id")?,
            src_node: optional_string(map, "src_node")?,
            dst_node: optional_string(map, "dst_node")?,
            session_id,
            ledger_gen: optional_string(map, "ledger_gen")?,
            ledger_seq: optional_u64(map, "ledger_seq")?,
            turn_id: optional_string(map, "turn_id")?,
            exec_id: optional_string(map, "exec_id")?,
            boot_epoch: optional_u64(map, "boot_epoch")?,
            seq: optional_u64(map, "seq")?,
            live_no: optional_u64(map, "live_no")?,
            gap_from: optional_u64(map, "gap_from")?,
            gap_to: optional_u64(map, "gap_to")?,
            ack_seq: optional_u64(map, "ack_seq")?,
            ack_ledger_seq: optional_u64(map, "ack_ledger_seq")?,
            terminal,
            bg_open: optional_bool(map, "bg_open")?,
            hook_id: optional_string(map, "hook_id")?,
            hook_kind,
            ts_ms,
        };
        header.validate()?;
        Ok(header)
    }

    /// Validates every `v2.1` protocol invariant, matching Dart `polyglot-core`
    /// 1:1.
    pub fn validate(&self) -> Result<(), EnvelopeError> {
        if self.v != ENVELOPE_PROTOCOL_VERSION {
            return Err(EnvelopeError::Format(format!(
                "unsupported protocol version: {} (expected {})",
                self.v, ENVELOPE_PROTOCOL_VERSION
            )));
        }
        require_non_empty(self.kind, "session_id", Some(self.session_id.as_str()))?;
        require_null_or_non_empty("src_node", self.src_node.as_deref())?;
        require_null_or_non_empty("dst_node", self.dst_node.as_deref())?;
        require_null_or_non_empty("ledger_gen", self.ledger_gen.as_deref())?;

        let safe_i64 = MAX_SAFE_JS_INT as i64;
        if self.ts_ms < -safe_i64 || self.ts_ms > safe_i64 {
            return Err(EnvelopeError::Format(format!(
                "ts_ms out of safe integer range: {}",
                self.ts_ms
            )));
        }

        validate_safe_u64("ledger_seq", self.ledger_seq)?;
        validate_safe_u64("boot_epoch", self.boot_epoch)?;
        validate_safe_u64("seq", self.seq)?;
        validate_safe_u64("live_no", self.live_no)?;
        validate_safe_u64("gap_from", self.gap_from)?;
        validate_safe_u64("gap_to", self.gap_to)?;
        validate_safe_u64("ack_seq", self.ack_seq)?;
        validate_safe_u64("ack_ledger_seq", self.ack_ledger_seq)?;

        if self.ledger_seq.is_some() && self.ledger_gen.as_deref().unwrap_or_default().is_empty() {
            return Err(EnvelopeError::Format(
                "ledger_seq requires non-empty ledger_gen".to_string(),
            ));
        }

        match self.kind {
            EnvelopeKind::Cmd => {
                require_non_empty(self.kind, "type", self.event_type.as_deref())?;
                require_non_empty(self.kind, "req_id", self.req_id.as_deref())?;
                forbid(self.kind, "seq", self.seq.is_some())?;
                forbid(self.kind, "live_no", self.live_no.is_some())?;
                forbid(self.kind, "gap_from", self.gap_from.is_some())?;
                forbid(self.kind, "gap_to", self.gap_to.is_some())?;
                forbid(self.kind, "ack_seq", self.ack_seq.is_some())?;
                forbid(self.kind, "ack_ledger_seq", self.ack_ledger_seq.is_some())?;
                forbid(self.kind, "terminal", self.terminal.is_some())?;
                forbid(self.kind, "bg_open", self.bg_open.is_some())?;
                if self.event_type.as_deref() == Some("hook.resolve") {
                    require_non_empty(self.kind, "hook_id", self.hook_id.as_deref())?;
                    if self.hook_kind.is_none() {
                        return Err(EnvelopeError::Format(
                            "hook.resolve cmd requires hook_kind".to_string(),
                        ));
                    }
                    require_non_empty(self.kind, "exec_id", self.exec_id.as_deref())?;
                } else {
                    forbid(self.kind, "hook_id", self.hook_id.is_some())?;
                    forbid(self.kind, "hook_kind", self.hook_kind.is_some())?;
                }
            }
            EnvelopeKind::EvtFact => {
                self.require_engine_seq()?;
                require_non_empty(self.kind, "type", self.event_type.as_deref())?;
                forbid(self.kind, "live_no", self.live_no.is_some())?;
                forbid(self.kind, "gap_from", self.gap_from.is_some())?;
                forbid(self.kind, "gap_to", self.gap_to.is_some())?;
                forbid(self.kind, "ack_seq", self.ack_seq.is_some())?;
                forbid(self.kind, "ack_ledger_seq", self.ack_ledger_seq.is_some())?;
                forbid(self.kind, "terminal", self.terminal.is_some())?;
                forbid(self.kind, "bg_open", self.bg_open.is_some())?;
            }
            EnvelopeKind::EvtLive => {
                self.require_engine_seq()?;
                require_non_empty(self.kind, "type", self.event_type.as_deref())?;
                if self.live_no.is_none() {
                    return Err(EnvelopeError::Format(
                        "evt.live requires live_no".to_string(),
                    ));
                }
                forbid(self.kind, "ledger_seq", self.ledger_seq.is_some())?;
                forbid(self.kind, "gap_from", self.gap_from.is_some())?;
                forbid(self.kind, "gap_to", self.gap_to.is_some())?;
                forbid(self.kind, "ack_seq", self.ack_seq.is_some())?;
                forbid(self.kind, "ack_ledger_seq", self.ack_ledger_seq.is_some())?;
                forbid(self.kind, "terminal", self.terminal.is_some())?;
                forbid(self.kind, "bg_open", self.bg_open.is_some())?;
            }
            EnvelopeKind::TurnStarted => {
                self.require_engine_seq()?;
                require_non_empty(self.kind, "turn_id", self.turn_id.as_deref())?;
                require_non_empty(self.kind, "exec_id", self.exec_id.as_deref())?;
                forbid(self.kind, "live_no", self.live_no.is_some())?;
                forbid(self.kind, "gap_from", self.gap_from.is_some())?;
                forbid(self.kind, "gap_to", self.gap_to.is_some())?;
                forbid(self.kind, "ack_seq", self.ack_seq.is_some())?;
                forbid(self.kind, "ack_ledger_seq", self.ack_ledger_seq.is_some())?;
                forbid(self.kind, "terminal", self.terminal.is_some())?;
                forbid(self.kind, "bg_open", self.bg_open.is_some())?;
                forbid(self.kind, "hook_id", self.hook_id.is_some())?;
                forbid(self.kind, "hook_kind", self.hook_kind.is_some())?;
            }
            EnvelopeKind::TurnEnded => {
                self.require_engine_seq()?;
                require_non_empty(self.kind, "turn_id", self.turn_id.as_deref())?;
                require_non_empty(self.kind, "exec_id", self.exec_id.as_deref())?;
                if self.terminal.is_none() {
                    return Err(EnvelopeError::Format(
                        "turn.ended requires terminal status".to_string(),
                    ));
                }
                if self.bg_open.is_none() {
                    return Err(EnvelopeError::Format(
                        "turn.ended requires bg_open".to_string(),
                    ));
                }
                forbid(self.kind, "live_no", self.live_no.is_some())?;
                forbid(self.kind, "gap_from", self.gap_from.is_some())?;
                forbid(self.kind, "gap_to", self.gap_to.is_some())?;
                forbid(self.kind, "ack_seq", self.ack_seq.is_some())?;
                forbid(self.kind, "ack_ledger_seq", self.ack_ledger_seq.is_some())?;
                forbid(self.kind, "hook_id", self.hook_id.is_some())?;
                forbid(self.kind, "hook_kind", self.hook_kind.is_some())?;
            }
            EnvelopeKind::HookOpened | EnvelopeKind::HookClosed => {
                self.require_engine_seq()?;
                require_non_empty(self.kind, "exec_id", self.exec_id.as_deref())?;
                require_non_empty(self.kind, "hook_id", self.hook_id.as_deref())?;
                if self.hook_kind.is_none() {
                    return Err(EnvelopeError::Format(format!(
                        "{} requires hook_kind",
                        self.kind.wire_name()
                    )));
                }
                forbid(self.kind, "live_no", self.live_no.is_some())?;
                forbid(self.kind, "gap_from", self.gap_from.is_some())?;
                forbid(self.kind, "gap_to", self.gap_to.is_some())?;
                forbid(self.kind, "ack_seq", self.ack_seq.is_some())?;
                forbid(self.kind, "ack_ledger_seq", self.ack_ledger_seq.is_some())?;
                forbid(self.kind, "terminal", self.terminal.is_some())?;
                forbid(self.kind, "bg_open", self.bg_open.is_some())?;
            }
            EnvelopeKind::BgDrained | EnvelopeKind::ResumeUpdated => {
                self.require_engine_seq()?;
                forbid(self.kind, "live_no", self.live_no.is_some())?;
                forbid(self.kind, "gap_from", self.gap_from.is_some())?;
                forbid(self.kind, "gap_to", self.gap_to.is_some())?;
                forbid(self.kind, "ack_seq", self.ack_seq.is_some())?;
                forbid(self.kind, "ack_ledger_seq", self.ack_ledger_seq.is_some())?;
                forbid(self.kind, "terminal", self.terminal.is_some())?;
                forbid(self.kind, "bg_open", self.bg_open.is_some())?;
                forbid(self.kind, "hook_id", self.hook_id.is_some())?;
                forbid(self.kind, "hook_kind", self.hook_kind.is_some())?;
            }
            EnvelopeKind::Gap => {
                self.require_engine_seq()?;
                let (Some(from), Some(to)) = (self.gap_from, self.gap_to) else {
                    return Err(EnvelopeError::Format(
                        "gap requires gap_from and gap_to".to_string(),
                    ));
                };
                if from == 0 || from > to {
                    return Err(EnvelopeError::Format(
                        "gap requires 1 <= gap_from <= gap_to".to_string(),
                    ));
                }
                if self.seq != Some(to + 1) {
                    return Err(EnvelopeError::Format(format!(
                        "gap seq ({:?}) must immediately follow gap_to ({to})",
                        self.seq
                    )));
                }
                forbid(self.kind, "live_no", self.live_no.is_some())?;
                forbid(self.kind, "ack_seq", self.ack_seq.is_some())?;
                forbid(self.kind, "ack_ledger_seq", self.ack_ledger_seq.is_some())?;
                forbid(self.kind, "terminal", self.terminal.is_some())?;
                forbid(self.kind, "bg_open", self.bg_open.is_some())?;
                forbid(self.kind, "hook_id", self.hook_id.is_some())?;
                forbid(self.kind, "hook_kind", self.hook_kind.is_some())?;
            }
            EnvelopeKind::EngineAck => {
                if self.boot_epoch.unwrap_or(0) == 0 || self.ack_seq.is_none() {
                    return Err(EnvelopeError::Format(
                        "engine.ack requires positive boot_epoch and ack_seq".to_string(),
                    ));
                }
                forbid(self.kind, "seq", self.seq.is_some())?;
                forbid(self.kind, "ledger_gen", self.ledger_gen.is_some())?;
                forbid(self.kind, "ledger_seq", self.ledger_seq.is_some())?;
                forbid(self.kind, "ack_ledger_seq", self.ack_ledger_seq.is_some())?;
                forbid(self.kind, "live_no", self.live_no.is_some())?;
                forbid(self.kind, "gap_from", self.gap_from.is_some())?;
                forbid(self.kind, "gap_to", self.gap_to.is_some())?;
                forbid(self.kind, "terminal", self.terminal.is_some())?;
                forbid(self.kind, "bg_open", self.bg_open.is_some())?;
                forbid(self.kind, "hook_id", self.hook_id.is_some())?;
                forbid(self.kind, "hook_kind", self.hook_kind.is_some())?;
            }
            EnvelopeKind::LedgerAck => {
                require_non_empty(self.kind, "ledger_gen", self.ledger_gen.as_deref())?;
                if self.ack_ledger_seq.is_none() {
                    return Err(EnvelopeError::Format(
                        "ledger.ack requires ack_ledger_seq".to_string(),
                    ));
                }
                forbid(self.kind, "seq", self.seq.is_some())?;
                forbid(self.kind, "ledger_seq", self.ledger_seq.is_some())?;
                forbid(self.kind, "boot_epoch", self.boot_epoch.is_some())?;
                forbid(self.kind, "ack_seq", self.ack_seq.is_some())?;
                forbid(self.kind, "live_no", self.live_no.is_some())?;
                forbid(self.kind, "gap_from", self.gap_from.is_some())?;
                forbid(self.kind, "gap_to", self.gap_to.is_some())?;
                forbid(self.kind, "terminal", self.terminal.is_some())?;
                forbid(self.kind, "bg_open", self.bg_open.is_some())?;
                forbid(self.kind, "hook_id", self.hook_id.is_some())?;
                forbid(self.kind, "hook_kind", self.hook_kind.is_some())?;
            }
        }

        Ok(())
    }

    fn require_engine_seq(&self) -> Result<(), EnvelopeError> {
        if self.boot_epoch.unwrap_or(0) == 0 {
            return Err(EnvelopeError::Format(format!(
                "{} requires positive boot_epoch",
                self.kind.wire_name()
            )));
        }
        if self.seq.unwrap_or(0) == 0 {
            return Err(EnvelopeError::Format(format!(
                "{} requires positive seq",
                self.kind.wire_name()
            )));
        }
        Ok(())
    }
}

/// Complete `v2.1` envelope pairing a structured header with raw payload bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub header: EnvelopeHeader,
    pub body: Vec<u8>,
}

impl Envelope {
    pub fn new(header: EnvelopeHeader, body: Vec<u8>) -> Self {
        Self { header, body }
    }
}

fn is_known_header_key(key: &str) -> bool {
    matches!(
        key,
        "v" | "kind"
            | "type"
            | "req_id"
            | "src_node"
            | "dst_node"
            | "session_id"
            | "ledger_gen"
            | "ledger_seq"
            | "turn_id"
            | "exec_id"
            | "boot_epoch"
            | "seq"
            | "live_no"
            | "gap_from"
            | "gap_to"
            | "ack_seq"
            | "ack_ledger_seq"
            | "terminal"
            | "bg_open"
            | "hook_id"
            | "hook_kind"
            | "ts_ms"
    )
}

fn require_string(map: &Map<String, Value>, key: &str) -> Result<String, EnvelopeError> {
    match map.get(key) {
        Some(Value::String(s)) => Ok(s.clone()),
        _ => Err(EnvelopeError::Format(format!(
            "header field \"{key}\" must be a string"
        ))),
    }
}

fn optional_string(map: &Map<String, Value>, key: &str) -> Result<Option<String>, EnvelopeError> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(EnvelopeError::Format(format!(
            "header field \"{key}\" must be a string"
        ))),
    }
}

fn require_u64(map: &Map<String, Value>, key: &str) -> Result<u64, EnvelopeError> {
    match map.get(key) {
        Some(Value::Number(n)) => n.as_u64().ok_or_else(|| {
            EnvelopeError::Format(format!(
                "header field \"{key}\" must be a non-negative integer"
            ))
        }),
        _ => Err(EnvelopeError::Format(format!(
            "header field \"{key}\" must be a non-negative integer"
        ))),
    }
}

fn optional_u64(map: &Map<String, Value>, key: &str) -> Result<Option<u64>, EnvelopeError> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => n.as_u64().map(Some).ok_or_else(|| {
            EnvelopeError::Format(format!(
                "header field \"{key}\" must be a non-negative integer"
            ))
        }),
        Some(_) => Err(EnvelopeError::Format(format!(
            "header field \"{key}\" must be a non-negative integer"
        ))),
    }
}

fn require_i64(map: &Map<String, Value>, key: &str) -> Result<i64, EnvelopeError> {
    match map.get(key) {
        Some(Value::Number(n)) => n.as_i64().ok_or_else(|| {
            EnvelopeError::Format(format!("header field \"{key}\" must be an integer"))
        }),
        _ => Err(EnvelopeError::Format(format!(
            "header field \"{key}\" must be an integer"
        ))),
    }
}

fn optional_bool(map: &Map<String, Value>, key: &str) -> Result<Option<bool>, EnvelopeError> {
    match map.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(_) => Err(EnvelopeError::Format(format!(
            "header field \"{key}\" must be a boolean"
        ))),
    }
}

fn validate_safe_u64(field: &str, value: Option<u64>) -> Result<(), EnvelopeError> {
    if let Some(v) = value {
        if v > MAX_SAFE_JS_INT {
            return Err(EnvelopeError::Format(format!(
                "{field} exceeds JS safe integer bound ({MAX_SAFE_JS_INT}): {v}"
            )));
        }
    }
    Ok(())
}

fn require_non_empty(
    kind: EnvelopeKind,
    field: &str,
    value: Option<&str>,
) -> Result<(), EnvelopeError> {
    match value {
        Some(v) if !v.is_empty() => Ok(()),
        _ => Err(EnvelopeError::Format(format!(
            "{} envelope requires non-empty \"{field}\"",
            kind.wire_name()
        ))),
    }
}

fn require_null_or_non_empty(field: &str, value: Option<&str>) -> Result<(), EnvelopeError> {
    if let Some(v) = value {
        if v.is_empty() {
            return Err(EnvelopeError::Format(format!(
                "\"{field}\" must be non-empty when present"
            )));
        }
    }
    Ok(())
}

fn forbid(kind: EnvelopeKind, field: &str, present: bool) -> Result<(), EnvelopeError> {
    if present {
        return Err(EnvelopeError::Format(format!(
            "{} envelope must not carry \"{field}\"",
            kind.wire_name()
        )));
    }
    Ok(())
}
