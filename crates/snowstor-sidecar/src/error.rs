//! Error types for the SnowStor authoritative local SQLite sidecar.

use snowstor_core::CoreError;
use thiserror::Error;

/// All errors that can be produced by `snowstor-sidecar`.
#[derive(Debug, Error)]
pub enum SidecarError {
    /// An underlying SQLite operation failed.
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// A filesystem operation failed.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// JSON (de)serialization failed.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    /// A core SnowStor type failed validation.
    #[error("core error: {0}")]
    Core(#[from] CoreError),
    /// Stored or supplied sidecar data was structurally invalid or out of range.
    #[error("invalid sidecar data: {0}")]
    InvalidData(String),
    /// A requested object does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// Adding an entity relation would introduce a cycle.
    #[error("entity relation cycle detected: {parent_id} -> {child_id}")]
    RelationCycle {
        /// Parent entity id of the rejected relation.
        parent_id: String,
        /// Child entity id of the rejected relation.
        child_id: String,
    },
    /// A configured `sqlite-vec` extension path failed local safety checks.
    #[error("unsafe sqlite-vec extension path: {0}")]
    UnsafeExtension(String),
    /// The internal connection mutex was poisoned by a panicking thread.
    #[error("sidecar database lock poisoned")]
    LockPoisoned,
}

/// Convenience result alias used throughout the crate.
pub type SidecarResult<T> = Result<T, SidecarError>;
