//! HTTP error mapping for the SnowStor read-only API.

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use snowstor_core::CoreError;
use snowstor_sidecar::SidecarError;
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

/// All errors that can be returned by API handlers.
#[derive(Debug, Error)]
pub enum ApiError {
    /// Malformed or invalid request input.
    #[error("{0}")]
    BadRequest(String),
    /// Requested resource was not found.
    #[error("not found: {0}")]
    NotFound(String),
    /// HTTP method is not allowed on a read-only resource.
    #[error("method not allowed")]
    MethodNotAllowed,
    /// Underlying sidecar error.
    #[error(transparent)]
    Sidecar(#[from] SidecarError),
    /// Internal server failure.
    #[error("internal error: {0}")]
    Internal(String),
}

impl ApiError {
    /// Return the HTTP status and stable error code for this error.
    pub fn status_and_code(&self) -> (StatusCode, &'static str) {
        match self {
            ApiError::BadRequest(_) => (StatusCode::BAD_REQUEST, "bad_request"),
            ApiError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            ApiError::MethodNotAllowed => (StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed"),
            ApiError::Sidecar(err) => match err {
                SidecarError::InvalidData(_) => (StatusCode::BAD_REQUEST, "invalid_data"),
                SidecarError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
                SidecarError::Core(core) => core_status_and_code(core),
                _ => (StatusCode::INTERNAL_SERVER_ERROR, "sidecar_error"),
            },
            ApiError::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
        }
    }
}

fn core_status_and_code(core: &CoreError) -> (StatusCode, &'static str) {
    match core {
        CoreError::InvalidVirtualPath | CoreError::InvalidTreeName => {
            (StatusCode::BAD_REQUEST, "invalid_path")
        }
        CoreError::InvalidBlobHash => (StatusCode::BAD_REQUEST, "invalid_blob_hash"),
        CoreError::Validation | CoreError::InvalidEntityMeta => {
            (StatusCode::BAD_REQUEST, "validation_error")
        }
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "core_error"),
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
