use std::path::PathBuf;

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
    pub fn is_auth_required(&self) -> bool {
        match self {
            Self::Rpc { code, message, .. } => {
                if *code == crate::acp::error_codes::AUTH_REQUIRED {
                    return true;
                }
                let lower = message.to_lowercase();
                lower.contains("auth")
                    || lower.contains("login")
                    || lower.contains("sign in")
                    || lower.contains("unauthorized")
                    || lower.contains("unauthenticated")
            }
            _ => false,
        }
    }
}

pub type Result<T> = std::result::Result<T, AcpdError>;
