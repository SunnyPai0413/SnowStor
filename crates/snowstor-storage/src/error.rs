//! Error types for the SnowStor storage layer.

use snowstor_core::CoreError;
use thiserror::Error;

/// All errors that can be produced by `snowstor-storage`.
#[derive(Debug, Error)]
pub enum StorageError {
    /// An underlying core domain error.
    #[error(transparent)]
    Core(#[from] CoreError),
    /// The requested key or object does not exist.
    #[error("not found: {0}")]
    NotFound(String),
    /// An S3 conditional write precondition failed (HTTP 412/409).
    #[error("precondition failed: {0}")]
    PreconditionFailed(String),
    /// The flake generation did not match the caller's expected generation.
    #[error("generation conflict: expected {expected}, actual {actual}")]
    GenerationConflict { expected: u64, actual: u64 },
    /// Persisted bytes did not match the digest encoded in their key.
    #[error("integrity mismatch for {key}: expected {expected}, actual {actual}")]
    IntegrityMismatch {
        key: String,
        expected: String,
        actual: String,
    },
    /// Incoming uploaded payload bytes did not match the caller-supplied key digest.
    #[error("upload digest mismatch for {key}: expected {expected}, actual {actual}")]
    UploadDigestMismatch {
        key: String,
        expected: String,
        actual: String,
    },
    /// Conditional writes are required but unsupported by the server.
    #[error("conditional write unsupported: {0}")]
    ConditionalWriteUnsupported(String),
    /// A manifest or tree references a dependency that does not exist.
    #[error("missing dependency: {0}")]
    MissingDependency(String),
    /// A transport-level HTTP error.
    #[error("http error: {0}")]
    Http(String),
    /// The S3 server returned an unexpected HTTP status.
    #[error("s3 status {status} for {key}: {body}")]
    S3Status {
        status: u16,
        key: String,
        body: String,
    },
    /// Local filesystem I/O error (for example temporary spool files).
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// The storage layer was in an unexpected state.
    #[error("invalid state: {0}")]
    InvalidState(String),
    /// A streaming upload exceeded the configured maximum payload size.
    #[error("payload too large: limit is {limit} bytes")]
    PayloadTooLarge { limit: u64 },
    /// `meta/snow.flake` is missing while archive data or history exists.
    #[error("missing active flake: {0}")]
    MissingActiveFlake(String),
}

/// Convenience result alias used throughout the storage crate.
pub type StorageResult<T> = Result<T, StorageError>;
