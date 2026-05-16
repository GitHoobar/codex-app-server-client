//! Error types.

use std::io;

use thiserror::Error;

/// JSON-RPC error code returned by the server when overloaded. Clients should
/// retry the request with exponential backoff and jitter.
pub const SERVER_OVERLOADED_CODE: i32 = -32001;

/// Top-level error type for the Codex client.
#[derive(Debug, Error)]
pub enum CodexError {
    /// JSON-RPC error returned by the server.
    #[error("rpc error {code}: {message}")]
    Rpc {
        /// JSON-RPC error code. `-32001` means the server is overloaded.
        code: i32,
        /// Human-readable error message from the server.
        message: String,
        /// Optional structured payload accompanying the error.
        data: Option<serde_json::Value>,
    },

    /// Failed to spawn or write to the `codex` subprocess.
    #[error("transport i/o error: {0}")]
    Io(#[from] io::Error),

    /// Failed to (de)serialize a JSON-RPC message.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    /// The transport (subprocess) closed before the operation completed.
    #[error("transport closed{}", .0.as_ref().map(|m| format!(": {m}")).unwrap_or_default())]
    TransportClosed(Option<String>),

    /// The client itself has been shut down.
    #[error("client is closed")]
    ClientClosed,

    /// An RPC request did not receive a response within the configured
    /// timeout.
    #[error("request timed out after {0:?}")]
    Timeout(std::time::Duration),

    /// A turn finished with status `failed`.
    #[error("turn failed: {message}")]
    TurnFailed {
        /// Error message reported by the server.
        message: String,
        /// Structured error info (often a `CodexErrorInfo` variant tag).
        details: Option<serde_json::Value>,
    },

    /// The client was misconfigured (e.g. missing required clientInfo).
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Catch-all for protocol violations we couldn't decode.
    #[error("protocol error: {0}")]
    Protocol(String),
}

impl CodexError {
    /// Whether this error represents an "overloaded" response (-32001).
    /// Callers should back off and retry.
    #[must_use]
    pub fn is_server_overloaded(&self) -> bool {
        matches!(self, CodexError::Rpc { code, .. } if *code == SERVER_OVERLOADED_CODE)
    }
}

/// Convenience alias used throughout the crate.
pub type Result<T, E = CodexError> = std::result::Result<T, E>;
