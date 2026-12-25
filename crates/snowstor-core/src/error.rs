//! Error types shared across the SnowStor core crate.

use thiserror::Error;

/// All errors that can be produced by `snowstor-core`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CoreError {
    /// A SHA-256 digest was not a valid 64-character lowercase hex string.
    #[error("invalid SHA-256 digest")]
    InvalidDigest,
    /// A `SnowPath` or S3 metadata key was malformed.
    #[error("invalid snow path")]
    InvalidSnowPath,
    /// A POSIX relative path was not normalized or contained forbidden segments.
    #[error("invalid relative path")]
    InvalidRelativePath,
    /// A POSIX virtual path (starting with `/`) was malformed.
    #[error("invalid virtual path")]
    InvalidVirtualPath,
    /// A manifest reference graph contained a cycle.
    #[error("cycle detected in manifest reference graph")]
    CycleDetected,
    /// Persisted bytes did not match the digest encoded in their key.
    #[error("digest mismatch")]
    DigestMismatch,
    /// JSON (de)serialization failed.
    #[error("serialization error")]
    Serialization,
    /// Zstandard compression or decompression failed.
    #[error("compression error")]
    Compression,
    /// Configuration loading or parsing failed.
    #[error("configuration error")]
    Config,
    /// A structural or semantic validation rule was violated.
    #[error("validation error")]
    Validation,
}

/// Convenience result alias used throughout the crate.
pub type CoreResult<T> = Result<T, CoreError>;

impl From<serde_json::Error> for CoreError {
    fn from(_: serde_json::Error) -> Self {
        Self::Serialization
    }
}
