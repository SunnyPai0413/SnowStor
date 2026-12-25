//! Object-store abstraction shared by the S3 and in-memory backends.

use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::Stream;
use serde::{Deserialize, Serialize};

use crate::error::{StorageError, StorageResult};

/// A boxed, `Send` future used to keep [`ObjectStore`] object-safe.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A boxed, `Send` stream of object byte chunks.
pub type ByteStream = Pin<Box<dyn Stream<Item = StorageResult<Bytes>> + Send>>;

/// Validate an S3 object key before it is used in any object request.
///
/// Keys must be non-empty, must not start or end with `/`, must not contain
/// empty segments (`//`), `.` or `..` segments, or NUL bytes.
pub fn validate_s3_object_key(key: &str) -> StorageResult<()> {
    if key.is_empty() {
        return Err(StorageError::InvalidState(
            "invalid S3 object key: key is empty".to_string(),
        ));
    }
    if key.contains('\0') {
        return Err(StorageError::InvalidState(format!(
            "invalid S3 object key (contains NUL): {key:?}"
        )));
    }
    if key.starts_with('/') || key.ends_with('/') {
        return Err(StorageError::InvalidState(format!(
            "invalid S3 object key (leading or trailing slash): {key:?}"
        )));
    }
    for segment in key.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(StorageError::InvalidState(format!(
                "invalid S3 object key (malformed path segment): {key:?}"
            )));
        }
    }
    Ok(())
}

/// Conditional-write precondition for a `PUT` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutCondition {
    /// Write without a conditional header.
    Unconditional,
    /// Require that the object does not already exist (`If-None-Match: *`).
    IfNoneMatchStar,
    /// Require that the object's current ETag matches (`If-Match: <etag>`).
    IfMatch(String),
}

/// Request payload for [`ObjectStore::put_object`].
#[derive(Debug, Clone)]
pub struct PutObjectRequest {
    /// Object key relative to the bucket.
    pub key: String,
    /// Raw object bytes.
    pub body: Bytes,
    /// Optional `Content-Type` header.
    pub content_type: Option<String>,
    /// Optional base64-encoded SHA-256 checksum header.
    pub checksum_sha256_b64: Option<String>,
    /// Conditional-write precondition.
    pub condition: PutCondition,
}

/// Request payload for [`ObjectStore::put_object_stream`].
pub struct PutObjectStreamRequest {
    /// Object key relative to the bucket.
    pub key: String,
    /// Streaming request body.
    pub body: ByteStream,
    /// Exact content length in bytes.
    pub content_length: u64,
    /// Hex-encoded SHA-256 digest of the request body.
    pub content_sha256_hex: String,
    /// Optional `Content-Type` header.
    pub content_type: Option<String>,
    /// Optional base64-encoded SHA-256 checksum header.
    pub checksum_sha256_b64: Option<String>,
    /// Conditional-write precondition.
    pub condition: PutCondition,
}

/// Response returned by [`ObjectStore::get_object_stream`].
pub struct GetObjectStreamResponse {
    /// Streaming object body.
    pub body: ByteStream,
    /// Object content length in bytes, when provided.
    pub content_length: Option<u64>,
    /// Server-assigned ETag, when provided.
    pub etag: Option<String>,
    /// Last modification timestamp, when provided.
    pub last_modified: Option<DateTime<Utc>>,
}

/// Response returned by [`ObjectStore::put_object`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutObjectResponse {
    /// Server-assigned ETag, when provided.
    pub etag: Option<String>,
}

/// Response returned by [`ObjectStore::get_object`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GetObjectResponse {
    /// Raw object bytes.
    pub body: Bytes,
    /// Server-assigned ETag, when provided.
    pub etag: Option<String>,
    /// Last modification timestamp, when provided.
    pub last_modified: Option<DateTime<Utc>>,
}

/// Response returned by [`ObjectStore::head_object`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadObjectResponse {
    /// Object size in bytes.
    pub size: u64,
    /// Server-assigned ETag, when provided.
    pub etag: Option<String>,
    /// Last modification timestamp, when provided.
    pub last_modified: Option<DateTime<Utc>>,
}

/// Summary entry returned by [`ObjectStore::list_objects`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectSummary {
    /// Object key relative to the bucket.
    pub key: String,
    /// Object size in bytes.
    pub size: u64,
    /// Server-assigned ETag, when provided.
    pub etag: Option<String>,
    /// Last modification timestamp, when provided.
    pub last_modified: Option<DateTime<Utc>>,
}

/// Capability probe results for an S3-compatible server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct S3Capabilities {
    /// Whether `x-amz-checksum-sha256` is accepted on PUT.
    pub checksum_sha256: bool,
    /// Whether `If-None-Match: *` is actually enforced on PUT.
    pub if_none_match: bool,
    /// Whether `If-Match: <etag>` is actually enforced on PUT.
    pub if_match: bool,
    /// Timestamp at which the capabilities were probed.
    pub probed_at: DateTime<Utc>,
    /// Human-readable probe notes and fallback warnings.
    pub notes: Vec<String>,
}

/// Object-safe asynchronous object store interface.
pub trait ObjectStore: Send + Sync {
    /// Ensure the configured bucket exists.
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>>;

    /// Put an object, honoring the request's conditional-write precondition.
    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>>;

    /// Put an object from a streaming body without buffering it in memory.
    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>>;

    /// Fetch an object and its metadata.
    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>>;

    /// Fetch an object as a streaming body without buffering it in memory.
    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>>;

    /// Fetch object metadata, returning `None` when the object does not exist.
    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>>;

    /// Delete an object.
    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>>;

    /// List all objects whose key starts with `prefix`.
    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>>;

    /// Probe and report server capabilities.
    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_s3_object_key_rejects_malformed_keys() {
        assert!(validate_s3_object_key("meta/snow.flake").is_ok());
        assert!(validate_s3_object_key(".uploads/abc-123").is_ok());
        assert!(validate_s3_object_key("blobs/sha256-abc").is_ok());

        for bad in [
            "",
            "/leading",
            "trailing/",
            "double//slash",
            ".",
            "..",
            "./meta",
            "meta/./snow.flake",
            "meta/../snow.flake",
            ".uploads/../meta/snow.flake",
            "meta/snow.flake\0",
        ] {
            assert!(
                validate_s3_object_key(bad).is_err(),
                "expected key {bad:?} to be rejected"
            );
        }
    }
}
