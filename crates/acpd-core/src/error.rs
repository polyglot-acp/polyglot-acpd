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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn rpc_err(code: i64, message: &str, data: Option<Value>) -> AcpdError {
        AcpdError::Rpc {
            method: "session/prompt".to_string(),
            code,
            message: message.to_string(),
            data,
        }
    }

    #[test]
    fn is_auth_required_does_not_misclassify_author_or_authority_node_id() {
        for benign in [
            "Missing required field authorityNodeId in knowledge snapshot",
            "Unknown author metadata field",
            "Non-authoritative replica rejected write",
            "Failed to serialize Co-Authored-By trailer",
            "OAuth redirect URI template stored successfully",
            "Invalid login callback URL",
            "Failed to render sign in form",
        ] {
            assert!(
                !rpc_err(-32602, benign, None).is_auth_required(),
                "must not misclassify benign message as auth_required: {benign}"
            );
        }
    }

    #[test]
    fn is_auth_required_detects_structured_codes_and_exact_auth_failures() {
        assert!(rpc_err(crate::acp::error_codes::AUTH_REQUIRED, "denied", None).is_auth_required());
        assert!(rpc_err(401, "denied", None).is_auth_required());
        assert!(rpc_err(
            -32001,
            "request rejected",
            Some(json!({ "code": "auth_required" }))
        )
        .is_auth_required());
        assert!(
            rpc_err(-32001, "request rejected", Some(json!({ "status": 401 }))).is_auth_required()
        );
        for auth_msg in [
            "HTTP 401",
            "HTTP 401 Unauthorized",
            "Authentication required before creating a session",
            "User is not logged in",
            "Please sign in again",
            "Login required to access workspace",
            "Invalid API key provided",
            "Token expired",
        ] {
            assert!(
                rpc_err(-32001, auth_msg, None).is_auth_required(),
                "must detect real auth error: {auth_msg}"
            );
        }
    }
}
