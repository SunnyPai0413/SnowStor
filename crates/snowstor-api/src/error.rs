//! HTTP error mapping for the SnowStor REST API.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use snowstor_core::CoreError;
use snowstor_sidecar::SidecarError;
use snowstor_storage::StorageError;
use thiserror::Error;

/// Machine-readable error payload inside [`ErrorResponse`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorBody {
    /// Stable error code string.
    pub code: String,
    /// Human-readable error description.
    pub message: String,
}

/// JSON error response body: `{ "error": { "code": "...", "message": "..." } }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorResponse {
    /// Error details.
    pub error: ErrorBody,
}

/// All errors that can be returned by REST API handlers.
#[derive(Debug, Error)]
pub enum ApiError {
    /// Underlying storage-layer error.
    #[error(transparent)]
    Storage(#[from] StorageError),
    /// Underlying core-domain error.
    #[error(transparent)]
    Core(#[from] CoreError),
    /// Underlying sidecar error.
    #[error(transparent)]
    Sidecar(#[from] SidecarError),
    /// Request body exceeded a configured size limit.
    #[error("{0}")]
    PayloadTooLarge(String),
    /// Request handling exceeded the configured timeout.
    #[error("request timed out")]
    RequestTimeout,
    /// Request validation error.
    #[error("{0}")]
    Validation(String),
    /// Malformed request (JSON, query, path, or body read failure).
    #[error("{0}")]
    BadRequest(String),
    /// Requested resource was not found.
    #[error("not found: {0}")]
    NotFound(String),
    /// Uploaded blob bytes did not match the caller-supplied blob key.
    #[error("upload hash mismatch: expected {expected}, actual {actual}")]
    UploadHashMismatch {
        /// Expected digest from the blob key.
        expected: String,
        /// Actual digest of the uploaded bytes.
        actual: String,
    },
    /// Sidecar endpoints were called while the sidecar is disabled.
    #[error("sidecar is not enabled")]
    SidecarDisabled,
    /// Conditional writes are required but unsupported by the backend.
    #[error("conditional write unsupported: {0}")]
    ConditionalWriteUnsupported(String),
    /// An internal blocking or background task failed.
    #[error("internal error: {0}")]
    Internal(String),
}

impl ApiError {
    /// Return the HTTP status and stable error code for this error.
    pub fn status_and_code(&self) -> (StatusCode, &'static str) {
        match self {
            ApiError::Storage(err) => match err {
                StorageError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
                StorageError::GenerationConflict { .. } => {
                    (StatusCode::CONFLICT, "generation_conflict")
                }
                StorageError::PreconditionFailed(_) => {
                    (StatusCode::PRECONDITION_FAILED, "precondition_failed")
                }
                StorageError::IntegrityMismatch { .. } => {
                    (StatusCode::INTERNAL_SERVER_ERROR, "integrity_mismatch")
                }
                StorageError::UploadDigestMismatch { .. } => {
                    (StatusCode::BAD_REQUEST, "upload_hash_mismatch")
                }
                StorageError::ConditionalWriteUnsupported(_) => {
                    (StatusCode::NOT_IMPLEMENTED, "conditional_write_unsupported")
                }
                StorageError::MissingDependency(_) => {
                    (StatusCode::BAD_REQUEST, "missing_dependency")
                }
                StorageError::Core(core) => core_status_and_code(core),
                StorageError::InvalidState(_) => (StatusCode::BAD_REQUEST, "invalid_state"),
                StorageError::PayloadTooLarge { .. } => {
                    (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large")
                }
                StorageError::MissingActiveFlake(_) => {
                    (StatusCode::INTERNAL_SERVER_ERROR, "missing_active_flake")
                }
                StorageError::Http(_) | StorageError::S3Status { .. } | StorageError::Io(_) => {
                    (StatusCode::INTERNAL_SERVER_ERROR, "storage_error")
                }
            },
            ApiError::Core(core) => core_status_and_code(core),
            ApiError::Sidecar(err) => match err {
                SidecarError::Core(core) => core_status_and_code(core),
                SidecarError::InvalidData(_) => (StatusCode::BAD_REQUEST, "invalid_data"),
                _ => (StatusCode::INTERNAL_SERVER_ERROR, "sidecar_error"),
            },
            ApiError::PayloadTooLarge(_) => (StatusCode::PAYLOAD_TOO_LARGE, "payload_too_large"),
            ApiError::RequestTimeout => (StatusCode::REQUEST_TIMEOUT, "request_timeout"),
            ApiError::Validation(_) => (StatusCode::BAD_REQUEST, "validation_error"),
            ApiError::BadRequest(_) => (StatusCode::BAD_REQUEST, "bad_request"),
            ApiError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            ApiError::UploadHashMismatch { .. } => {
                (StatusCode::BAD_REQUEST, "upload_hash_mismatch")
            }
            ApiError::SidecarDisabled => (StatusCode::NOT_IMPLEMENTED, "sidecar_disabled"),
            ApiError::ConditionalWriteUnsupported(_) => {
                (StatusCode::NOT_IMPLEMENTED, "conditional_write_unsupported")
            }
            ApiError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
        }
    }
}

fn core_status_and_code(core: &CoreError) -> (StatusCode, &'static str) {
    match core {
        CoreError::InvalidDigest => (StatusCode::BAD_REQUEST, "invalid_digest"),
        CoreError::InvalidSnowPath => (StatusCode::BAD_REQUEST, "invalid_snow_path"),
        CoreError::InvalidRelativePath => (StatusCode::BAD_REQUEST, "invalid_relative_path"),
        CoreError::InvalidVirtualPath => (StatusCode::BAD_REQUEST, "invalid_virtual_path"),
        CoreError::CycleDetected => (StatusCode::BAD_REQUEST, "cycle_detected"),
        CoreError::Validation => (StatusCode::BAD_REQUEST, "validation_error"),
        CoreError::DigestMismatch | CoreError::Serialization | CoreError::Compression => {
            (StatusCode::INTERNAL_SERVER_ERROR, "integrity_mismatch")
        }
        CoreError::Config => (StatusCode::INTERNAL_SERVER_ERROR, "config_error"),
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, code) = self.status_and_code();
        let body = ErrorResponse {
            error: ErrorBody {
                code: code.to_string(),
                message: self.to_string(),
            },
        };
        (status, Json(body)).into_response()
    }
}
