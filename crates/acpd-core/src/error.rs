use std::path::PathBuf;

use thiserror::Error;

/// Errors returned by `acpd-core` specification loaders and protocol parsers.
#[derive(Debug, Error)]
pub enum AcpdError {
    #[error("I/O error reading {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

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
}

pub type Result<T> = std::result::Result<T, AcpdError>;
