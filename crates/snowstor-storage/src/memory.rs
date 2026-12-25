//! Thread-safe in-memory [`ObjectStore`] used for tests and local emulation.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{stream, StreamExt};
use snowstor_core::{sha256_base64, sha256_bytes};

use crate::error::{StorageError, StorageResult};
use crate::object_store::{
    BoxFuture, ByteStream, GetObjectResponse, GetObjectStreamResponse, HeadObjectResponse,
    ObjectStore, ObjectSummary, PutCondition, PutObjectRequest, PutObjectResponse,
    PutObjectStreamRequest, S3Capabilities,
};

/// Clock function type shared by the memory store and [`crate::SnowStore`].
pub type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

#[derive(Debug, Clone)]
struct StoredObject {
    body: Bytes,
    etag: String,
    last_modified: DateTime<Utc>,
    #[allow(dead_code)]
    content_type: Option<String>,
}

#[derive(Debug, Default)]
struct Inner {
    objects: BTreeMap<String, StoredObject>,
    bucket_ensured: bool,
}

/// A thread-safe, configurable in-memory object store.
///
/// Capability toggles allow tests to simulate S3-compatible servers that lack
/// conditional-write enforcement or checksum validation.
#[derive(Clone)]
pub struct MemoryObjectStore {
    inner: Arc<Mutex<Inner>>,
    /// Clock used for `last_modified` timestamps and capability probe times.
    pub now: Clock,
    /// Whether the simulated server enforces `If-None-Match: *`.
    pub support_if_none_match: bool,
    /// Whether the simulated server enforces `If-Match: <etag>`.
    pub support_if_match: bool,
    /// Whether the simulated server validates `x-amz-checksum-sha256`.
    pub support_checksum_sha256: bool,
}

impl Default for MemoryObjectStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryObjectStore {
    /// Create a store with all capabilities enabled and the system UTC clock.
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner::default())),
            now: Arc::new(Utc::now),
            support_if_none_match: true,
            support_if_match: true,
            support_checksum_sha256: true,
        }
    }

    /// Create a store with all capabilities enabled and a custom clock.
    pub fn new_with_clock(now: Clock) -> Self {
        let mut store = Self::new();
        store.now = now;
        store
    }

    /// Builder: replace the clock.
    pub fn with_clock(mut self, now: Clock) -> Self {
        self.now = now;
        self
    }

    /// Mutable setter for the clock.
    pub fn set_clock(&mut self, now: Clock) {
        self.now = now;
    }

    /// Mutable setter for the clock using a plain closure.
    pub fn set_clock_fn<F>(&mut self, now: F)
    where
        F: Fn() -> DateTime<Utc> + Send + Sync + 'static,
    {
        self.now = Arc::new(now);
    }

    /// Create a store with custom capabilities and the system UTC clock.
    pub fn new_with_capabilities(
        support_if_none_match: bool,
        support_if_match: bool,
        support_checksum_sha256: bool,
    ) -> Self {
        Self::new().with_capabilities(
            support_if_none_match,
            support_if_match,
            support_checksum_sha256,
        )
    }

    /// Create a store with a custom clock and capabilities.
    pub fn with_clock_and_capabilities(
        clock: Clock,
        support_if_none_match: bool,
        support_if_match: bool,
        support_checksum_sha256: bool,
    ) -> Self {
        Self::new_with_clock(clock).with_capabilities(
            support_if_none_match,
            support_if_match,
            support_checksum_sha256,
        )
    }

    /// Builder: replace the clock with a plain closure.
    pub fn with_clock_fn<F>(mut self, now: F) -> Self
    where
        F: Fn() -> DateTime<Utc> + Send + Sync + 'static,
    {
        self.now = Arc::new(now);
        self
    }

    /// Builder: configure all capability toggles.
    pub fn with_capabilities(
        mut self,
        support_if_none_match: bool,
        support_if_match: bool,
        support_checksum_sha256: bool,
    ) -> Self {
        self.support_if_none_match = support_if_none_match;
        self.support_if_match = support_if_match;
        self.support_checksum_sha256 = support_checksum_sha256;
        self
    }

    /// Builder: toggle `If-None-Match` enforcement.
    pub fn support_if_none_match(mut self, enabled: bool) -> Self {
        self.support_if_none_match = enabled;
        self
    }

    /// Builder: toggle `If-Match` enforcement.
    pub fn support_if_match(mut self, enabled: bool) -> Self {
        self.support_if_match = enabled;
        self
    }

    /// Builder: toggle checksum validation.
    pub fn support_checksum_sha256(mut self, enabled: bool) -> Self {
        self.support_checksum_sha256 = enabled;
        self
    }

    /// Mutable setter for `If-None-Match` enforcement.
    pub fn set_support_if_none_match(&mut self, enabled: bool) {
        self.support_if_none_match = enabled;
    }

    /// Mutable setter for `If-Match` enforcement.
    pub fn set_support_if_match(&mut self, enabled: bool) {
        self.support_if_match = enabled;
    }

    /// Mutable setter for checksum validation.
    pub fn set_support_checksum_sha256(&mut self, enabled: bool) {
        self.support_checksum_sha256 = enabled;
    }

    /// Replace the raw bytes of an existing object without updating its ETag.
    ///
    /// This is a test helper used to inject bit-rot.
    pub fn corrupt_raw_bytes(
        &self,
        key: impl AsRef<str>,
        bytes: impl AsRef<[u8]>,
    ) -> StorageResult<()> {
        let key = key.as_ref();
        let mut inner = self.inner.lock().expect("memory store lock poisoned");
        let object = inner
            .objects
            .get_mut(key)
            .ok_or_else(|| StorageError::NotFound(key.to_string()))?;
        object.body = Bytes::copy_from_slice(bytes.as_ref());
        Ok(())
    }

    /// Override the `last_modified` timestamp of an existing object.
    pub fn set_last_modified(&self, key: impl AsRef<str>, ts: DateTime<Utc>) -> StorageResult<()> {
        let key = key.as_ref();
        let mut inner = self.inner.lock().expect("memory store lock poisoned");
        let object = inner
            .objects
            .get_mut(key)
            .ok_or_else(|| StorageError::NotFound(key.to_string()))?;
        object.last_modified = ts;
        Ok(())
    }

    /// Return the raw stored bytes for `key`, bypassing integrity checks.
    pub fn raw_bytes(&self, key: impl AsRef<str>) -> Option<Bytes> {
        let inner = self.inner.lock().expect("memory store lock poisoned");
        inner
            .objects
            .get(key.as_ref())
            .map(|object| object.body.clone())
    }

    /// Return all keys currently stored in the memory backend.
    pub fn keys(&self) -> Vec<String> {
        let inner = self.inner.lock().expect("memory store lock poisoned");
        inner.objects.keys().cloned().collect()
    }

    /// Return whether `key` currently exists.
    pub fn contains(&self, key: impl AsRef<str>) -> bool {
        let inner = self.inner.lock().expect("memory store lock poisoned");
        inner.objects.contains_key(key.as_ref())
    }

    /// Return the number of stored objects.
    pub fn len(&self) -> usize {
        let inner = self.inner.lock().expect("memory store lock poisoned");
        inner.objects.len()
    }

    /// Return whether the store is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn now_ts(&self) -> DateTime<Utc> {
        (self.now)()
    }
}

fn etag_for(body: &[u8]) -> String {
    format!("\"{}\"", snowstor_core::sha256_bytes(body))
}

fn etags_match(stored: &str, expected: &str) -> bool {
    stored == expected || stored.trim_matches('"') == expected.trim_matches('"')
}

impl MemoryObjectStore {
    /// Convenience wrapper for [`ObjectStore::ensure_bucket`].
    pub async fn ensure_bucket(&self) -> StorageResult<()> {
        ObjectStore::ensure_bucket(self).await
    }

    /// Convenience wrapper for [`ObjectStore::put_object`].
    pub async fn put_object(&self, req: PutObjectRequest) -> StorageResult<PutObjectResponse> {
        ObjectStore::put_object(self, req).await
    }

    /// Convenience wrapper for [`ObjectStore::put_object_stream`].
    pub async fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> StorageResult<PutObjectResponse> {
        ObjectStore::put_object_stream(self, req).await
    }

    /// Convenience wrapper for [`ObjectStore::get_object`].
    pub async fn get_object(&self, key: &str) -> StorageResult<GetObjectResponse> {
        ObjectStore::get_object(self, key).await
    }

    /// Convenience wrapper for [`ObjectStore::get_object_stream`].
    pub async fn get_object_stream(&self, key: &str) -> StorageResult<GetObjectStreamResponse> {
        ObjectStore::get_object_stream(self, key).await
    }

    /// Convenience wrapper for [`ObjectStore::head_object`].
    pub async fn head_object(&self, key: &str) -> StorageResult<Option<HeadObjectResponse>> {
        ObjectStore::head_object(self, key).await
    }

    /// Convenience wrapper for [`ObjectStore::delete_object`].
    pub async fn delete_object(&self, key: &str) -> StorageResult<()> {
        ObjectStore::delete_object(self, key).await
    }

    /// Convenience wrapper for [`ObjectStore::list_objects`].
    pub async fn list_objects(&self, prefix: &str) -> StorageResult<Vec<ObjectSummary>> {
        ObjectStore::list_objects(self, prefix).await
    }

    /// Convenience wrapper for [`ObjectStore::capabilities`].
    pub async fn capabilities(&self) -> StorageResult<S3Capabilities> {
        ObjectStore::capabilities(self).await
    }
}

impl ObjectStore for MemoryObjectStore {
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move {
            let mut inner = self.inner.lock().expect("memory store lock poisoned");
            inner.bucket_ensured = true;
            Ok(())
        })
    }

    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move {
            if self.support_checksum_sha256 {
                if let Some(expected) = &req.checksum_sha256_b64 {
                    let actual = sha256_base64(&req.body);
                    if *expected != actual {
                        return Err(StorageError::IntegrityMismatch {
                            key: req.key,
                            expected: expected.clone(),
                            actual,
                        });
                    }
                }
            }

            let mut inner = self.inner.lock().expect("memory store lock poisoned");

            match &req.condition {
                PutCondition::Unconditional => {}
                PutCondition::IfNoneMatchStar => {
                    if self.support_if_none_match && inner.objects.contains_key(&req.key) {
                        return Err(StorageError::PreconditionFailed(req.key));
                    }
                }
                PutCondition::IfMatch(expected) => {
                    if self.support_if_match {
                        match inner.objects.get(&req.key) {
                            Some(existing) if etags_match(&existing.etag, expected) => {}
                            _ => return Err(StorageError::PreconditionFailed(req.key)),
                        }
                    }
                }
            }

            let etag = etag_for(&req.body);
            let last_modified = self.now_ts();
            inner.objects.insert(
                req.key,
                StoredObject {
                    body: req.body,
                    etag: etag.clone(),
                    last_modified,
                    content_type: req.content_type,
                },
            );
            Ok(PutObjectResponse { etag: Some(etag) })
        })
    }

    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move {
            let PutObjectStreamRequest {
                key,
                body,
                content_length,
                content_sha256_hex,
                content_type,
                checksum_sha256_b64,
                condition,
            } = req;
            let mut buffer = Vec::new();
            let mut stream = body;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                buffer.extend_from_slice(&chunk);
            }
            if buffer.len() as u64 != content_length {
                return Err(StorageError::Http(format!(
                    "streaming put content length mismatch for {key}: declared {content_length}, received {}",
                    buffer.len()
                )));
            }
            let actual = sha256_bytes(&buffer);
            if actual.as_str() != content_sha256_hex {
                return Err(StorageError::IntegrityMismatch {
                    key: key.clone(),
                    expected: content_sha256_hex,
                    actual: actual.as_str().to_string(),
                });
            }
            ObjectStore::put_object(
                self,
                PutObjectRequest {
                    key,
                    body: Bytes::from(buffer),
                    content_type,
                    checksum_sha256_b64,
                    condition,
                },
            )
            .await
        })
    }

    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>> {
        Box::pin(async move {
            let inner = self.inner.lock().expect("memory store lock poisoned");
            let object = inner
                .objects
                .get(key)
                .ok_or_else(|| StorageError::NotFound(key.to_string()))?;
            Ok(GetObjectResponse {
                body: object.body.clone(),
                etag: Some(object.etag.clone()),
                last_modified: Some(object.last_modified),
            })
        })
    }

    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>> {
        Box::pin(async move {
            let inner = self.inner.lock().expect("memory store lock poisoned");
            let object = inner
                .objects
                .get(key)
                .ok_or_else(|| StorageError::NotFound(key.to_string()))?;
            let content_length = object.body.len() as u64;
            let body: ByteStream = Box::pin(stream::iter(vec![Ok(object.body.clone())]));
            Ok(GetObjectStreamResponse {
                body,
                content_length: Some(content_length),
                etag: Some(object.etag.clone()),
                last_modified: Some(object.last_modified),
            })
        })
    }

    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>> {
        Box::pin(async move {
            let inner = self.inner.lock().expect("memory store lock poisoned");
            Ok(inner.objects.get(key).map(|object| HeadObjectResponse {
                size: object.body.len() as u64,
                etag: Some(object.etag.clone()),
                last_modified: Some(object.last_modified),
            }))
        })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            let mut inner = self.inner.lock().expect("memory store lock poisoned");
            inner
                .objects
                .remove(key)
                .map(|_| ())
                .ok_or_else(|| StorageError::NotFound(key.to_string()))
        })
    }

    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>> {
        Box::pin(async move {
            let inner = self.inner.lock().expect("memory store lock poisoned");
            let summaries = inner
                .objects
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, object)| ObjectSummary {
                    key: key.clone(),
                    size: object.body.len() as u64,
                    etag: Some(object.etag.clone()),
                    last_modified: Some(object.last_modified),
                })
                .collect();
            Ok(summaries)
        })
    }

    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>> {
        Box::pin(async move {
            Ok(S3Capabilities {
                checksum_sha256: self.support_checksum_sha256,
                if_none_match: self.support_if_none_match,
                if_match: self.support_if_match,
                probed_at: self.now_ts(),
                notes: Vec::new(),
            })
        })
    }
}
