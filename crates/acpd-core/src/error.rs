use std::path::PathBuf;
use std::sync::OnceLock;

use regex::Regex;
use serde_json::Value;
use thiserror::Error;

/// Errors returned by `acpd-core` specification loaders, transport, and runtime engine.
#[derive(Debug, Error)]
pub enum AcpdError {
    #[error("I/O error reading {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("I/O error: {0}")]
    IoRaw(#[from] std::io::Error),

    #[error("Failed to parse YAML manifest {path}: {source}")]
    Yaml {
        path: String,
        #[source]
        source: serde_yaml::Error,
    },

    #[error("Failed to parse JSON payload: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Invalid provider manifest {path}: {message}")]
    InvalidManifest { path: String, message: String },

    #[error("ACP transport error: {0}")]
    Transport(String),

    #[error("ACP RPC \"{method}\" failed ({code}): {message}")]
    Rpc {
        method: String,
        code: i64,
        message: String,
        data: Option<Value>,
    },

    #[error("Timed out: {0}")]
    Timeout(String),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Protocol error: {0}")]
    Protocol(String),
}

impl AcpdError {
    /// Returns `true` when this error is a JSON-RPC `-32601 Method not found` response.
    pub fn is_method_not_found(&self) -> bool {
        matches!(
            self,
            Self::Rpc {
                code: crate::acp::error_codes::METHOD_NOT_FOUND,
                ..
            }
        )
    }

    /// Returns `true` when this error indicates authentication is required.
    ///
    /// Checks structured JSON-RPC / HTTP error codes and structured `data` fields first,
    /// falling back to strict word-bounded auth-failure phrases so unrelated identifiers
    /// such as `"author"` or `"authorityNodeId"` are never misclassified.
    pub fn is_auth_required(&self) -> bool {
        match self {
            Self::Rpc {
                code,
                message,
                data,
                ..
            } => {
                if *code == crate::acp::error_codes::AUTH_REQUIRED || *code == 401 {
                    return true;
                }
                if data.as_ref().is_some_and(data_indicates_auth_required) {
                    return true;
                }
                auth_required_message_regex().is_match(message)
            }
            _ => false,
        }
    }
}

fn data_indicates_auth_required(data: &Value) -> bool {
    const STRUCTURED_CODE_KEYS: &[&str] = &["code", "errorCode", "error_code", "status", "reason"];
    const AUTH_CODES: &[&str] = &[
        "auth_required",
        "authentication_required",
        "unauthenticated",
        "unauthorized",
        "invalid_api_key",
        "invalid_token",
        "token_expired",
        "login_required",
    ];
    let Some(obj) = data.as_object() else {
        return false;
    };
    for key in STRUCTURED_CODE_KEYS {
        let Some(val) = obj.get(*key) else {
            continue;
        };
        if val.as_i64() == Some(401) || val.as_i64() == Some(crate::acp::error_codes::AUTH_REQUIRED)
        {
            return true;
        }
        if let Some(s) = val.as_str() {
            let normalized = s.trim().to_ascii_lowercase();
            if AUTH_CODES.contains(&normalized.as_str()) {
                return true;
            }
        }
    }
    false
}

fn auth_required_message_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?i)\b(?:unauthorized|unauthenticated|auth(?:entication)?[_\s-]+(?:required|failed|expired|error|invalid)|not\s+(?:authenticated|logged\s+in|signed\s+in)|please\s+(?:log\s*in|sign\s+in)|(?:log\s*in|sign\s+in)\s+required|invalid[_\s-]+(?:api[_\s-]*key|token|credentials?)|missing[_\s-]+(?:api[_\s-]*key|credentials?)|token[_\s-]+expired|http\s*401)\b",
        )
        .expect("valid auth_required regex")
    })
}

pub type Result<T> = std::result::Result<T, AcpdError>;
