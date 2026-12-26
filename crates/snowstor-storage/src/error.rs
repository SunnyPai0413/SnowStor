//! Error types for the local SnowStor blob storage layer.

use snowstor_core::CoreError;
use thiserror::Error;

/// All errors that can be produced by `snowstor-storage`.
#[derive(Debug, Error)]
pub enum StorageError {
    /// An underlying core domain error (for example an invalid blob hash).
    #[error(transparent)]
    Core(#[from] CoreError),
    /// The requested blob does not exist.
    #[error("blob not found: {0}")]
    NotFound(String),
    /// The requested hash algorithm has no streaming verifier available.
    #[error("unsupported hash algorithm for streaming verification")]
    UnsupportedAlgorithm,
    /// Streamed or staged bytes did not match the expected blob hash.
    #[error("integrity mismatch: expected {expected}, actual {actual}")]
    IntegrityMismatch {
        /// The expected full blob hash (`<algorithm>-<hex>`).
        expected: String,
        /// The actual full blob hash (`<algorithm>-<hex>`).
        actual: String,
    },
    /// The storage layer was in an unexpected state.
    #[error("invalid state: {0}")]
    InvalidState(String),
    /// Local filesystem I/O error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// Convenience result alias used throughout the storage crate.
pub type StorageResult<T> = Result<T, StorageError>;
