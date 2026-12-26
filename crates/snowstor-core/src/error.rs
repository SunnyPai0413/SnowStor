//! Error types shared across the SnowStor core crate.

use thiserror::Error;

/// All errors that can be produced by `snowstor-core`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CoreError {
    /// A blob hash was not a valid `<algorithm>-<64-lower-hex>` string.
    #[error("invalid blob hash")]
    InvalidBlobHash,
    /// The requested hash algorithm is not supported for the operation.
    #[error("unsupported hash algorithm")]
    UnsupportedAlgorithm,
    /// A POSIX virtual path was not a normalized relative path.
    #[error("invalid virtual path")]
    InvalidVirtualPath,
    /// A tree name did not match `^[a-z0-9][a-z0-9._-]{0,63}$`.
    #[error("invalid tree name")]
    InvalidTreeName,
    /// Entity metadata was malformed, out of range, or used forbidden fields.
    #[error("invalid entity metadata")]
    InvalidEntityMeta,
    /// A ULID was malformed or used non-canonical Crockford Base32 characters.
    #[error("invalid ULID")]
    InvalidUlid,
    /// Configuration loading, parsing, or validation failed.
    #[error("configuration error")]
    Config,
    /// JSON (de)serialization failed.
    #[error("serialization error")]
    Serialization,
    /// A filesystem operation failed.
    #[error("I/O error")]
    Io,
    /// A structural or semantic validation rule was violated.
    #[error("validation error")]
    Validation,
    /// Persisted bytes did not match their expected digest.
    #[error("digest mismatch")]
    DigestMismatch,
}

/// Convenience result alias used throughout the crate.
pub type CoreResult<T> = Result<T, CoreError>;

impl From<serde_json::Error> for CoreError {
    fn from(_: serde_json::Error) -> Self {
        Self::Serialization
    }
}

impl From<std::io::Error> for CoreError {
    fn from(_: std::io::Error) -> Self {
        Self::Io
    }
}
