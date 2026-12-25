//! Error types for the SnowStor local SQLite sidecar.

use snowstor_core::CoreError;
use thiserror::Error;

/// All errors that can be produced by `snowstor-sidecar`.
#[derive(Debug, Error)]
pub enum SidecarError {
    /// An underlying SQLite operation failed.
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// A filesystem operation (such as creating the database parent directory) failed.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// JSON (de)serialization of sidecar state failed.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    /// A core SnowStor type failed validation while reading or writing sidecar data.
    #[error("core error: {0}")]
    Core(#[from] CoreError),
    /// Stored sidecar data was structurally invalid or out of range.
    #[error("invalid sidecar data: {0}")]
    InvalidData(String),
    /// The internal connection mutex was poisoned by a panicking thread.
    #[error("sidecar database lock poisoned")]
    LockPoisoned,
    /// A cancellable sidecar operation was cancelled before completing.
    #[error("sidecar operation cancelled")]
    Cancelled,
}

/// Convenience result alias used throughout the crate.
pub type SidecarResult<T> = Result<T, SidecarError>;
