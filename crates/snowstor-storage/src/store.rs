//! High-level SnowStor storage facade over an [`ObjectStore`].

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::Arc;

use base64::Engine as _;
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use snowstor_core::{
    check_acyclic, compute_closure as core_compute_closure,
    compute_referrers as core_compute_referrers, sha256_base64, sha256_bytes, AppConfig, BlobKey,
    ClosureResult, ConditionalWriteMode, CoreError, FlakeConfig, FlakeHistoryEntry,
    FlakeHistoryKey, FsTree, GcConfig, Manifest, PinnedObject, PinnedTree, PinnedTreeHistory,
    Sha256Hex, SnowFlake, SnowPath, TreeDiff, TreeKey, ACTIVE_FLAKE_KEY, MAX_DAG_DEPTH,
    MAX_DAG_NODES,
};
use uuid::Uuid;

use crate::error::{StorageError, StorageResult};
use crate::object_store::{
    validate_s3_object_key, ByteStream, ObjectStore, PutCondition, PutObjectRequest,
    PutObjectStreamRequest, S3Capabilities,
};

/// Prefix for all metadata objects.
pub const META_PREFIX: &str = "meta/";
/// Prefix for immutable blob objects.
pub const BLOBS_PREFIX: &str = "blobs/";
/// Prefix for temporary staging uploads.
pub const UPLOADS_PREFIX: &str = ".uploads/";
/// Prefix for manifest objects.
pub const OBJECTS_PREFIX: &str = "meta/objects/";
/// Prefix for tree objects.
pub const TREES_PREFIX: &str = "meta/trees/";
/// Prefix for immutable flake history snapshots.
pub const FLAKE_HISTORY_PREFIX: &str = "meta/flake-history/";
/// SHA-256 hex digest of an empty byte sequence.
pub const EMPTY_SHA256_HEX: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// Injectable clock function type.
pub type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

struct SpooledUpload {
    temp: tempfile::NamedTempFile,
    file: tokio::fs::File,
    digest_bytes: Vec<u8>,
    size: u64,
}

async fn spool_stream<S>(mut stream: S, max_bytes: Option<u64>) -> StorageResult<SpooledUpload>
where
    S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
{
    use tokio::io::{AsyncSeekExt, AsyncWriteExt};

    let temp = tempfile::NamedTempFile::new()?;
    let std_file = temp.as_file().try_clone()?;
    let mut file = tokio::fs::File::from_std(std_file);
    let mut hasher = Sha256::new();
    let mut size: u64 = 0;

    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        let chunk_len = chunk.len() as u64;
        if let Some(limit) = max_bytes {
            let exceeded = match size.checked_add(chunk_len) {
                Some(total) => total > limit,
                None => true,
            };
            if exceeded {
                return Err(StorageError::PayloadTooLarge { limit });
            }
        }
        hasher.update(&chunk);
        file.write_all(&chunk).await?;
        size += chunk_len;
    }

    file.flush().await?;
    file.seek(std::io::SeekFrom::Start(0)).await?;
    let digest_bytes = hasher.finalize().to_vec();
    Ok(SpooledUpload {
        temp,
        file,
        digest_bytes,
        size,
    })
}

fn stream_file_chunks(file: tokio::fs::File) -> ByteStream {
    use tokio::io::AsyncReadExt;

    const CHUNK_SIZE: usize = 64 * 1024;
    Box::pin(futures::stream::unfold(
        (file, vec![0u8; CHUNK_SIZE], false),
        |(mut file, mut buf, finished)| async move {
            if finished {
                return None;
            }
            match file.read(&mut buf).await {
                Ok(0) => None,
                Ok(n) => {
                    let chunk = Bytes::copy_from_slice(&buf[..n]);
                    Some((Ok(chunk), (file, buf, false)))
                }
                Err(err) => Some((Err(StorageError::Io(err)), (file, buf, true))),
            }
        },
    ))
}

/// Result of a blob upload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobUploadResult {
    /// Content-addressed blob key.
    pub blob_key: BlobKey,
    /// Blob size in bytes.
    pub size: u64,
    /// Whether an existing identical blob was reused.
    pub deduplicated: bool,
}

/// Result of a manifest upload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestPutResult {
    /// Derived content-addressed snow path.
    pub snow_path: SnowPath,
    /// Canonical manifest digest.
    pub digest: Sha256Hex,
    /// Persisted S3 key of the manifest.
    pub manifest_key: String,
    /// Whether an existing identical manifest was reused.
    pub deduplicated: bool,
}

/// Result of an `FsTree` snapshot upload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreePutResult {
    /// Persisted tree key.
    pub tree_key: TreeKey,
    /// Digest of the exact persisted bytes.
    pub digest: Sha256Hex,
    /// Number of tree entries.
    pub entry_count: usize,
    /// Whether an existing identical tree was reused.
    pub deduplicated: bool,
}

/// High-level SnowStor storage facade.
pub struct SnowStore {
    /// Underlying object store backend.
    pub store: Arc<dyn ObjectStore>,
    /// Single-writer mutex serializing `SnowFlake` mutations.
    pub flake_lock: Arc<tokio::sync::Mutex<()>>,
    /// Garbage-collection configuration.
    pub gc_config: GcConfig,
    /// Flake history retention configuration.
    pub flake_config: FlakeConfig,
    /// Conditional-write mode.
    pub conditional_mode: ConditionalWriteMode,
    /// Injectable clock.
    pub now: Clock,
}

impl SnowStore {
    /// Create a store facade using the system UTC clock.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        gc_config: GcConfig,
        flake_config: FlakeConfig,
        conditional_mode: ConditionalWriteMode,
    ) -> Self {
        Self::new_with_clock(
            store,
            gc_config,
            flake_config,
            conditional_mode,
            Arc::new(Utc::now),
        )
    }

    /// Create a store facade with an injectable clock.
    pub fn new_with_clock(
        store: Arc<dyn ObjectStore>,
        gc_config: GcConfig,
        flake_config: FlakeConfig,
        conditional_mode: ConditionalWriteMode,
        now: Clock,
    ) -> Self {
        Self {
            store,
            flake_lock: Arc::new(tokio::sync::Mutex::new(())),
            gc_config,
            flake_config,
            conditional_mode,
            now,
        }
    }

    /// Create a store facade from an [`AppConfig`].
    pub fn from_config(store: Arc<dyn ObjectStore>, config: &AppConfig) -> Self {
        Self::new(
            store,
            config.gc.clone(),
            config.flake.clone(),
            config.s3.conditional_writes,
        )
    }

    /// Create a store facade from an [`AppConfig`] with an injectable clock.
    pub fn from_config_with_clock(
        store: Arc<dyn ObjectStore>,
        config: &AppConfig,
        now: Clock,
    ) -> Self {
        Self::new_with_clock(
            store,
            config.gc.clone(),
            config.flake.clone(),
            config.s3.conditional_writes,
            now,
        )
    }

    /// Builder: replace the clock.
    pub fn with_clock(mut self, now: Clock) -> Self {
        self.now = now;
        self
    }

    /// Return the underlying object store.
    pub fn object_store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// Return the current timestamp from the injected clock.
    pub fn current_time(&self) -> DateTime<Utc> {
        (self.now)()
    }

    /// Ensure the configured bucket exists.
    pub async fn ensure_bucket(&self) -> StorageResult<()> {
        self.store.ensure_bucket().await
    }

    /// Probe or return cached object-store capabilities.
    pub async fn capabilities(&self) -> StorageResult<S3Capabilities> {
        self.store.capabilities().await
    }

    async fn prepare_put(
        &self,
        key: &str,
        condition: PutCondition,
        checksum: Option<String>,
    ) -> StorageResult<(PutCondition, Option<String>)> {
        match self.conditional_mode {
            ConditionalWriteMode::Off => Ok((PutCondition::Unconditional, checksum)),
            ConditionalWriteMode::Auto | ConditionalWriteMode::Require => {
                let capabilities = self.store.capabilities().await?;
                let mut checksum = checksum;
                if checksum.is_some() && !capabilities.checksum_sha256 {
                    tracing::warn!(
                        key = %key,
                        "omitting x-amz-checksum-sha256 because the server does not support it"
                    );
                    checksum = None;
                }
                let effective = match condition {
                    PutCondition::Unconditional => PutCondition::Unconditional,
                    PutCondition::IfNoneMatchStar => {
                        if capabilities.if_none_match {
                            PutCondition::IfNoneMatchStar
                        } else if self.conditional_mode == ConditionalWriteMode::Require {
                            return Err(StorageError::ConditionalWriteUnsupported(
                                "server does not enforce If-None-Match".to_string(),
                            ));
                        } else {
                            tracing::warn!(
                                key = %key,
                                "omitting If-None-Match because the server does not enforce it"
                            );
                            PutCondition::Unconditional
                        }
                    }
                    PutCondition::IfMatch(etag) => {
                        if capabilities.if_match {
                            PutCondition::IfMatch(etag)
                        } else if self.conditional_mode == ConditionalWriteMode::Require {
                            return Err(StorageError::ConditionalWriteUnsupported(
                                "server does not enforce If-Match".to_string(),
                            ));
                        } else {
                            tracing::warn!(
                                key = %key,
                                "omitting If-Match because the server does not enforce it"
                            );
                            PutCondition::Unconditional
                        }
                    }
                };
                Ok((effective, checksum))
            }
        }
    }

    async fn put_immutable_bytes(
        &self,
        key: &str,
        body: Bytes,
        content_type: &str,
        expected_digest: &Sha256Hex,
    ) -> StorageResult<bool> {
        let checksum = Some(sha256_base64(&body));
        let (condition, checksum) = self
            .prepare_put(key, PutCondition::IfNoneMatchStar, checksum)
            .await?;
        let request = PutObjectRequest {
            key: key.to_string(),
            body,
            content_type: Some(content_type.to_string()),
            checksum_sha256_b64: checksum,
            condition,
        };
        match self.store.put_object(request).await {
            Ok(_) => Ok(false),
            Err(StorageError::PreconditionFailed(_)) => {
                let existing = self.store.get_object(key).await?;
                let actual = sha256_bytes(&existing.body);
                if actual != *expected_digest {
                    return Err(StorageError::IntegrityMismatch {
                        key: key.to_string(),
                        expected: expected_digest.as_str().to_string(),
                        actual: actual.as_str().to_string(),
                    });
                }
                Ok(true)
            }
            Err(err) => Err(err),
        }
    }

    async fn put_mutable_bytes(
        &self,
        key: &str,
        body: Bytes,
        content_type: &str,
        condition: PutCondition,
    ) -> StorageResult<Option<String>> {
        let checksum = Some(sha256_base64(&body));
        let (condition, checksum) = self.prepare_put(key, condition, checksum).await?;
        let request = PutObjectRequest {
            key: key.to_string(),
            body,
            content_type: Some(content_type.to_string()),
            checksum_sha256_b64: checksum,
            condition,
        };
        let response = self.store.put_object(request).await?;
        Ok(response.etag)
    }

    // ---------------------------------------------------------------------
    // Blobs
    // ---------------------------------------------------------------------

    /// Upload a blob with a known key, verifying the bytes match the key.
    pub async fn put_blob_with_key(
        &self,
        key: &BlobKey,
        data: Bytes,
    ) -> StorageResult<BlobUploadResult> {
        let actual = sha256_bytes(&data);
        if actual.as_str() != key.hex() {
            return Err(StorageError::IntegrityMismatch {
                key: key.s3_key(),
                expected: key.hex().to_string(),
                actual: actual.as_str().to_string(),
            });
        }
        let size = data.len() as u64;
        let deduplicated = self
            .put_immutable_bytes(
                &key.s3_key(),
                data,
                "application/octet-stream",
                key.digest(),
            )
            .await?;
        Ok(BlobUploadResult {
            blob_key: key.clone(),
            size,
            deduplicated,
        })
    }

    /// Stream a blob with a known key, verifying the SHA-256 digest matches the
    /// key before committing it to object storage.
    pub async fn put_blob_with_key_stream<S>(
        &self,
        key: &BlobKey,
        stream: S,
        max_bytes: Option<u64>,
    ) -> StorageResult<BlobUploadResult>
    where
        S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
    {
        let spooled = spool_stream(stream, max_bytes).await?;
        let size = spooled.size;
        let deduplicated = self.put_spooled_blob_stream(key, spooled).await?;
        Ok(BlobUploadResult {
            blob_key: key.clone(),
            size,
            deduplicated,
        })
    }

    async fn put_spooled_blob_stream(
        &self,
        key: &BlobKey,
        spooled: SpooledUpload,
    ) -> StorageResult<bool> {
        let SpooledUpload {
            temp,
            file,
            digest_bytes,
            size,
        } = spooled;
        let actual_hex = hex::encode(&digest_bytes);
        if actual_hex != key.hex() {
            drop(temp);
            return Err(StorageError::IntegrityMismatch {
                key: key.s3_key(),
                expected: key.hex().to_string(),
                actual: actual_hex,
            });
        }
        let checksum_b64 = base64::engine::general_purpose::STANDARD.encode(&digest_bytes);
        let s3_key = key.s3_key();
        let (condition, checksum) = self
            .prepare_put(&s3_key, PutCondition::IfNoneMatchStar, Some(checksum_b64))
            .await?;
        let request = PutObjectStreamRequest {
            key: s3_key.clone(),
            body: stream_file_chunks(file),
            content_length: size,
            content_sha256_hex: key.hex().to_string(),
            content_type: Some("application/octet-stream".to_string()),
            checksum_sha256_b64: checksum,
            condition,
        };
        let result = self.store.put_object_stream(request).await;
        drop(temp);
        match result {
            Ok(_) => Ok(false),
            Err(StorageError::PreconditionFailed(_)) => {
                match self.verify_blob_integrity(key).await? {
                    Some(_) => Ok(true),
                    None => Err(StorageError::NotFound(key.s3_key())),
                }
            }
            Err(err) => Err(err),
        }
    }

    /// Spool a non-seekable stream to a temporary file, hash it incrementally,
    /// enforce `max_bytes`, and stream it to object storage.
    pub async fn put_blob_stream_bounded<S>(
        &self,
        stream: S,
        max_bytes: Option<u64>,
    ) -> StorageResult<BlobUploadResult>
    where
        S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
    {
        let spooled = spool_stream(stream, max_bytes).await?;
        let digest_hex = hex::encode(&spooled.digest_bytes);
        let key = BlobKey::parse(&format!("sha256-{digest_hex}"))?;
        let size = spooled.size;
        let deduplicated = self.put_spooled_blob_stream(&key, spooled).await?;
        Ok(BlobUploadResult {
            blob_key: key,
            size,
            deduplicated,
        })
    }

    /// Spool a non-seekable stream to a temporary file, hash it, and commit it.
    pub async fn put_blob_stream<S>(&self, stream: S) -> StorageResult<BlobUploadResult>
    where
        S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
    {
        self.put_blob_stream_bounded(stream, None).await
    }

    /// Upload bytes to a unique `.uploads/<uuid>` staging key.
    pub async fn stage_upload(&self, data: impl AsRef<[u8]>) -> StorageResult<String> {
        let bytes = Bytes::copy_from_slice(data.as_ref());
        let key = format!("{UPLOADS_PREFIX}{}", Uuid::new_v4());
        let checksum = Some(sha256_base64(&bytes));
        let (condition, checksum) = self
            .prepare_put(&key, PutCondition::Unconditional, checksum)
            .await?;
        let request = PutObjectRequest {
            key: key.clone(),
            body: bytes,
            content_type: Some("application/octet-stream".to_string()),
            checksum_sha256_b64: checksum,
            condition,
        };
        self.store.put_object(request).await?;
        Ok(key)
    }

    /// Spool a stream and upload it to a unique `.uploads/<uuid>` staging key.
    pub async fn stage_upload_stream<S>(&self, stream: S) -> StorageResult<String>
    where
        S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
    {
        let spooled = spool_stream(stream, None).await?;
        let SpooledUpload {
            temp,
            file,
            digest_bytes,
            size,
        } = spooled;
        let key = format!("{UPLOADS_PREFIX}{}", Uuid::new_v4());
        let checksum_b64 = base64::engine::general_purpose::STANDARD.encode(&digest_bytes);
        let (condition, checksum) = self
            .prepare_put(&key, PutCondition::Unconditional, Some(checksum_b64))
            .await?;
        let request = PutObjectStreamRequest {
            key: key.clone(),
            body: stream_file_chunks(file),
            content_length: size,
            content_sha256_hex: hex::encode(&digest_bytes),
            content_type: Some("application/octet-stream".to_string()),
            checksum_sha256_b64: checksum,
            condition,
        };
        let result = self.store.put_object_stream(request).await;
        drop(temp);
        result?;
        Ok(key)
    }

    /// Remove a `.uploads/` staging object, treating a missing object as success.
    pub async fn cleanup_staging(&self, key: impl AsRef<str>) -> StorageResult<()> {
        let key = key.as_ref();
        if !key.starts_with(UPLOADS_PREFIX) {
            return Err(StorageError::InvalidState(format!(
                "not a staging key: {key}"
            )));
        }
        validate_s3_object_key(key)?;
        match self.store.delete_object(key).await {
            Ok(()) | Err(StorageError::NotFound(_)) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Stream a blob while verifying its bytes against the content-addressed key.
    ///
    /// The final non-empty chunk is withheld until the stream reaches EOF and
    /// the SHA-256 digest matches the key. For any corrupted non-empty blob the
    /// stream therefore yields fewer bytes than `Content-Length` before
    /// returning [`StorageError::IntegrityMismatch`], so even a raw transport
    /// consumer observes a truncated response instead of a complete 200 OK body.
    pub async fn get_blob_stream(&self, key: &BlobKey) -> StorageResult<(ByteStream, Option<u64>)> {
        let s3_key = key.s3_key();
        let response = self.store.get_object_stream(&s3_key).await?;
        if response.content_length == Some(0) && key.hex() != EMPTY_SHA256_HEX {
            return Err(StorageError::IntegrityMismatch {
                key: s3_key,
                expected: key.hex().to_string(),
                actual: EMPTY_SHA256_HEX.to_string(),
            });
        }
        let expected_hex = key.hex().to_string();
        let verifying = futures::stream::unfold(
            (
                response.body,
                Sha256::new(),
                expected_hex,
                s3_key,
                None::<Bytes>,
                false,
            ),
            |(mut inner, mut hasher, expected, s3_key, mut pending, finished)| async move {
                if finished {
                    return None;
                }
                loop {
                    match inner.next().await {
                        Some(Ok(chunk)) if chunk.is_empty() => continue,
                        Some(Ok(chunk)) => {
                            hasher.update(&chunk);
                            if let Some(previous) = pending.replace(chunk) {
                                return Some((
                                    Ok(previous),
                                    (inner, hasher, expected, s3_key, pending, false),
                                ));
                            }
                        }
                        Some(Err(err)) => {
                            return Some((Err(err), (inner, hasher, expected, s3_key, None, true)));
                        }
                        None => {
                            let actual = hex::encode(hasher.finalize());
                            if actual != expected {
                                return Some((
                                    Err(StorageError::IntegrityMismatch {
                                        key: s3_key.clone(),
                                        expected,
                                        actual,
                                    }),
                                    (inner, Sha256::new(), String::new(), s3_key, None, true),
                                ));
                            }
                            return match pending {
                                Some(last) => Some((
                                    Ok(last),
                                    (inner, Sha256::new(), expected, s3_key, None, true),
                                )),
                                None => None,
                            };
                        }
                    }
                }
            },
        );
        let body: ByteStream = Box::pin(verifying);
        Ok((body, response.content_length))
    }

    /// Verify an existing blob by streaming it and checking its SHA-256 digest.
    pub async fn verify_blob_integrity(&self, key: &BlobKey) -> StorageResult<Option<u64>> {
        match self.get_blob_stream(key).await {
            Ok((mut stream, _content_length)) => {
                let mut length = 0u64;
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk?;
                    length += chunk.len() as u64;
                }
                Ok(Some(length))
            }
            Err(StorageError::NotFound(_)) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Fetch a blob and verify its bytes against the content-addressed key.
    pub async fn get_blob(&self, key: &BlobKey) -> StorageResult<Bytes> {
        let (mut stream, _content_length) = self.get_blob_stream(key).await?;
        let mut buffer = BytesMut::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            buffer.extend_from_slice(&chunk);
        }
        Ok(buffer.freeze())
    }

    /// Check whether a blob exists, returning its size when present.
    pub async fn head_blob(&self, key: &BlobKey) -> StorageResult<Option<u64>> {
        Ok(self
            .store
            .head_object(&key.s3_key())
            .await?
            .map(|head| head.size))
    }

    // ---------------------------------------------------------------------
    // Manifests
    // ---------------------------------------------------------------------

    async fn fetch_manifest_for_graph(&self, snow_path: &SnowPath) -> StorageResult<Manifest> {
        let key = snow_path.s3_key();
        let response = match self.store.get_object(&key).await {
            Ok(response) => response,
            Err(StorageError::NotFound(_)) => return Err(StorageError::NotFound(key)),
            Err(err) => return Err(err),
        };
        let actual = sha256_bytes(&response.body);
        if actual != *snow_path.digest() {
            return Err(StorageError::IntegrityMismatch {
                key,
                expected: snow_path.digest().as_str().to_string(),
                actual: actual.as_str().to_string(),
            });
        }
        Ok(Manifest::from_verified_bytes(
            &response.body,
            snow_path.digest(),
        )?)
    }

    /// Load manifests breadth-first while enforcing [`MAX_DAG_NODES`] and
    /// [`MAX_DAG_DEPTH`] before any unbounded graph can be fetched into memory.
    async fn load_manifests_bounded(
        &self,
        mut loaded: BTreeMap<SnowPath, Manifest>,
        mut queue: VecDeque<(SnowPath, usize)>,
        mut queued: HashSet<SnowPath>,
        missing_as_dependency: bool,
    ) -> StorageResult<BTreeMap<SnowPath, Manifest>> {
        while let Some((snow_path, depth)) = queue.pop_front() {
            if depth > MAX_DAG_DEPTH {
                return Err(StorageError::Core(CoreError::Validation));
            }
            if loaded.contains_key(&snow_path) {
                continue;
            }
            if loaded.len() >= MAX_DAG_NODES {
                return Err(StorageError::Core(CoreError::Validation));
            }
            match self.fetch_manifest_for_graph(&snow_path).await {
                Ok(manifest) => {
                    let child_depth = depth.saturating_add(1);
                    for child in manifest.referenced_objects() {
                        if loaded.contains_key(&child) {
                            continue;
                        }
                        if queued.insert(child.clone()) {
                            if queued.len() > MAX_DAG_NODES {
                                return Err(StorageError::Core(CoreError::Validation));
                            }
                            if child_depth > MAX_DAG_DEPTH {
                                return Err(StorageError::Core(CoreError::Validation));
                            }
                            queue.push_back((child, child_depth));
                        }
                    }
                    loaded.insert(snow_path, manifest);
                }
                Err(StorageError::NotFound(key)) => {
                    if missing_as_dependency {
                        return Err(StorageError::MissingDependency(key));
                    }
                    return Err(StorageError::NotFound(key));
                }
                Err(err) => return Err(err),
            }
        }
        Ok(loaded)
    }

    async fn preload_manifests(
        &self,
        roots: &[SnowPath],
        missing_as_dependency: bool,
    ) -> StorageResult<BTreeMap<SnowPath, Manifest>> {
        let mut queue = VecDeque::new();
        let mut queued = HashSet::new();
        for root in roots {
            if queued.insert(root.clone()) {
                if queued.len() > MAX_DAG_NODES {
                    return Err(StorageError::Core(CoreError::Validation));
                }
                queue.push_back((root.clone(), 1));
            }
        }
        self.load_manifests_bounded(BTreeMap::new(), queue, queued, missing_as_dependency)
            .await
    }

    /// Validate, deduplicate-check, and persist a manifest.
    pub async fn put_manifest(&self, manifest: &Manifest) -> StorageResult<ManifestPutResult> {
        manifest.validate()?;
        let bytes = manifest.canonical_bytes()?;
        let digest = sha256_bytes(&bytes);
        let snow_path = SnowPath::new(digest.clone(), &manifest.name)?;

        for blob in manifest.referenced_blobs() {
            if self.store.head_object(&blob.s3_key()).await?.is_none() {
                return Err(StorageError::MissingDependency(format!(
                    "blob {}",
                    blob.as_str()
                )));
            }
        }

        let mut loaded = BTreeMap::new();
        loaded.insert(snow_path.clone(), manifest.clone());
        let mut queued = HashSet::new();
        queued.insert(snow_path.clone());
        let mut queue = VecDeque::new();
        for child in manifest.referenced_objects() {
            if loaded.contains_key(&child) {
                continue;
            }
            if queued.insert(child.clone()) {
                if queued.len() > MAX_DAG_NODES {
                    return Err(StorageError::Core(CoreError::Validation));
                }
                queue.push_back((child, 2));
            }
        }
        let loaded = self
            .load_manifests_bounded(loaded, queue, queued, true)
            .await?;

        match check_acyclic(&snow_path, manifest, |path| {
            loaded.get(path).cloned().ok_or(CoreError::Validation)
        }) {
            Ok(()) => {}
            Err(CoreError::CycleDetected) => {
                return Err(StorageError::Core(CoreError::CycleDetected));
            }
            Err(err) => return Err(StorageError::Core(err)),
        }

        let manifest_key = snow_path.s3_key();
        let deduplicated = self
            .put_immutable_bytes(
                &manifest_key,
                Bytes::from(bytes),
                "application/json",
                &digest,
            )
            .await?;

        Ok(ManifestPutResult {
            snow_path,
            digest,
            manifest_key,
            deduplicated,
        })
    }

    /// Fetch and verify a manifest.
    pub async fn get_manifest(&self, snow_path: &SnowPath) -> StorageResult<Manifest> {
        self.fetch_manifest_for_graph(snow_path).await
    }

    // ---------------------------------------------------------------------
    // Trees
    // ---------------------------------------------------------------------

    /// Persist an immutable `FsTree` snapshot.
    pub async fn put_tree(&self, tree: &FsTree) -> StorageResult<TreePutResult> {
        let (persisted, tree_key) = tree.serialize_persisted()?;
        for snow_path in tree.entries.values() {
            if self.store.head_object(&snow_path.s3_key()).await?.is_none() {
                return Err(StorageError::MissingDependency(format!(
                    "object {}",
                    snow_path.as_str()
                )));
            }
        }
        let digest = tree_key.digest().clone();
        let entry_count = tree.entries.len();
        let deduplicated = self
            .put_immutable_bytes(
                &tree_key.s3_key(),
                Bytes::from(persisted),
                "application/octet-stream",
                &digest,
            )
            .await?;
        Ok(TreePutResult {
            tree_key,
            digest,
            entry_count,
            deduplicated,
        })
    }

    /// Fetch and verify an `FsTree` snapshot.
    pub async fn get_tree(&self, tree_key: &TreeKey) -> StorageResult<FsTree> {
        let key = tree_key.as_str();
        let response = self.store.get_object(key).await?;
        let actual = sha256_bytes(&response.body);
        if actual != *tree_key.digest() {
            return Err(StorageError::IntegrityMismatch {
                key: key.to_string(),
                expected: tree_key.digest().as_str().to_string(),
                actual: actual.as_str().to_string(),
            });
        }
        Ok(FsTree::from_verified_bytes(&response.body, tree_key)?)
    }

    /// Compute the deterministic diff between two tree snapshots.
    pub async fn diff_trees(&self, from: &TreeKey, to: &TreeKey) -> StorageResult<TreeDiff> {
        let from_tree = self.get_tree(from).await?;
        let to_tree = self.get_tree(to).await?;
        Ok(from_tree.diff(&to_tree))
    }

    // ---------------------------------------------------------------------
    // Snow Flake
    // ---------------------------------------------------------------------

    pub(crate) async fn load_flake_optional(
        &self,
    ) -> StorageResult<Option<(SnowFlake, Option<String>)>> {
        match self.store.get_object(ACTIVE_FLAKE_KEY).await {
            Ok(response) => {
                let flake = SnowFlake::from_bytes(&response.body)?;
                Ok(Some((flake, response.etag)))
            }
            Err(StorageError::NotFound(_)) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Load the active flake for a mutating operation.
    ///
    /// A genuinely new archive (no active flake and no retained history) is
    /// initialized as generation 0. If `meta/snow.flake` is missing while any
    /// historical flake object exists, fail closed rather than silently
    /// reinitializing the archive at generation 0.
    async fn load_active_flake_for_mutation(&self) -> StorageResult<(SnowFlake, Option<String>)> {
        match self.load_flake_optional().await? {
            Some(found) => Ok(found),
            None => {
                let history = self.store.list_objects(FLAKE_HISTORY_PREFIX).await?;
                if !history.is_empty() {
                    return Err(StorageError::InvalidState(
                        "active meta/snow.flake is missing while flake history exists; refusing implicit reinitialization"
                            .to_string(),
                    ));
                }
                Ok((SnowFlake::empty(self.current_time()), None))
            }
        }
    }

    /// Verify the complete reachable manifest and blob dependency closure of
    /// `roots` before a pin is published.
    ///
    /// Pin-time validation verifies each reachable manifest's content digest,
    /// traverses the dependency closure cycle-safely within the per-request
    /// [`MAX_DAG_NODES`]/[`MAX_DAG_DEPTH`] bounds (acyclicity is enforced when
    /// manifests are admitted through [`SnowStore::put_manifest`]), and checks
    /// that every referenced blob exists via `head_object`. It intentionally
    /// does **not** read or hash blob payloads: full blob payload digest
    /// scrubbing is performed by [`crate::scrub::run_scrub`], while read-time
    /// verification is performed by [`SnowStore::get_blob_stream`] and
    /// [`SnowStore::get_blob`].
    async fn verify_closure_dependencies(&self, roots: &[SnowPath]) -> StorageResult<()> {
        if roots.is_empty() {
            return Ok(());
        }
        let loaded = self.preload_manifests(roots, true).await?;
        for manifest in loaded.values() {
            for blob in manifest.referenced_blobs() {
                if self.store.head_object(&blob.s3_key()).await?.is_none() {
                    return Err(StorageError::MissingDependency(format!(
                        "blob {}",
                        blob.as_str()
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn retained_history_entries(&self, flake: &SnowFlake) -> Vec<FlakeHistoryEntry> {
        let mut entries = flake.history.clone();
        entries.sort_by_key(|entry| entry.generation);
        let retention = self.flake_config.history_retention;
        if retention == 0 {
            entries.clear();
        } else if entries.len() > retention {
            let excess = entries.len() - retention;
            entries.drain(0..excess);
        }
        entries
    }

    pub(crate) async fn archive_prefixes_have_objects(&self) -> StorageResult<bool> {
        for prefix in [
            FLAKE_HISTORY_PREFIX,
            OBJECTS_PREFIX,
            TREES_PREFIX,
            BLOBS_PREFIX,
        ] {
            if !self.store.list_objects(prefix).await?.is_empty() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) async fn history_root_flakes(
        &self,
        active: &SnowFlake,
    ) -> StorageResult<(Vec<FlakeHistoryEntry>, Vec<SnowFlake>)> {
        let history_entries = self.retained_history_entries(active);
        let mut flakes = vec![active.clone()];
        for entry in &history_entries {
            let historical = self.get_historical_flake(&entry.flake_key).await?;
            flakes.push(historical);
        }
        Ok((history_entries, flakes))
    }

    pub(crate) async fn load_root_flakes_detailed(
        &self,
    ) -> StorageResult<(Option<SnowFlake>, Vec<FlakeHistoryEntry>, Vec<SnowFlake>)> {
        let Some((active, _etag)) = self.load_flake_optional().await? else {
            return Ok((None, Vec::new(), Vec::new()));
        };
        let (history_entries, flakes) = self.history_root_flakes(&active).await?;
        Ok((Some(active), history_entries, flakes))
    }

    pub(crate) async fn root_direct_objects(
        &self,
        flakes: &[SnowFlake],
    ) -> StorageResult<(BTreeSet<SnowPath>, BTreeSet<TreeKey>)> {
        let mut direct_objects = BTreeSet::new();
        let mut tree_keys = BTreeSet::new();
        for flake in flakes {
            direct_objects.extend(flake.all_pinned_objects());
            tree_keys.extend(flake.all_pinned_tree_keys());
        }
        for tree_key in &tree_keys {
            let tree = self.get_tree(tree_key).await?;
            direct_objects.extend(tree.entries.values().cloned());
        }
        Ok((direct_objects, tree_keys))
    }

    /// Traverse every manifest reachable from `roots` for archive-wide
    /// maintenance (GC, scrub, live-path queries).
    ///
    /// Unlike the per-request admission traversals, this archive-wide walk is
    /// intentionally **not** capped at [`MAX_DAG_NODES`]: active plus retained
    /// historical roots may legitimately reference more than 100,000 manifests
    /// in total even though each individual pinned tree was admitted within the
    /// per-request cap. A single shared [`HashSet`] visited set keeps the walk
    /// cycle-safe across all roots, and [`MAX_DAG_DEPTH`] still bounds depth.
    pub(crate) async fn collect_reachable_manifests(
        &self,
        roots: &BTreeSet<SnowPath>,
    ) -> StorageResult<(BTreeSet<SnowPath>, BTreeSet<BlobKey>)> {
        let mut visited: HashSet<SnowPath> = HashSet::new();
        let mut blobs = BTreeSet::new();
        let mut queued: HashSet<SnowPath> = HashSet::new();
        let mut queue: VecDeque<(SnowPath, usize)> = VecDeque::new();
        for root in roots {
            if queued.insert(root.clone()) {
                queue.push_back((root.clone(), 1));
            }
        }
        while let Some((snow_path, depth)) = queue.pop_front() {
            if depth > MAX_DAG_DEPTH {
                return Err(StorageError::Core(CoreError::Validation));
            }
            if !visited.insert(snow_path.clone()) {
                continue;
            }
            let manifest = self.get_manifest(&snow_path).await?;
            blobs.extend(manifest.referenced_blobs());
            let child_depth = depth.saturating_add(1);
            for child in manifest.referenced_objects() {
                if visited.contains(&child) {
                    continue;
                }
                if queued.insert(child.clone()) {
                    if child_depth > MAX_DAG_DEPTH {
                        return Err(StorageError::Core(CoreError::Validation));
                    }
                    queue.push_back((child, child_depth));
                }
            }
        }
        Ok((visited.into_iter().collect(), blobs))
    }

    /// Fetch the active `SnowFlake` and its ETag, or an empty flake if absent.
    pub async fn get_flake(&self) -> StorageResult<(SnowFlake, Option<String>)> {
        match self.load_flake_optional().await? {
            Some(found) => Ok(found),
            None => Ok((SnowFlake::empty(self.current_time()), None)),
        }
    }

    /// Return the retained history entries from the active flake.
    pub async fn get_flake_history(&self) -> StorageResult<Vec<FlakeHistoryEntry>> {
        let (flake, _etag) = self.get_flake().await?;
        Ok(self.retained_history_entries(&flake))
    }

    /// Fetch and verify a historical flake snapshot.
    pub async fn get_historical_flake(&self, key: &FlakeHistoryKey) -> StorageResult<SnowFlake> {
        let key_str = key.as_str();
        let response = self.store.get_object(key_str).await?;
        let actual = sha256_bytes(&response.body);
        if actual != *key.digest() {
            return Err(StorageError::IntegrityMismatch {
                key: key_str.to_string(),
                expected: key.digest().as_str().to_string(),
                actual: actual.as_str().to_string(),
            });
        }
        Ok(SnowFlake::from_verified_history_bytes(&response.body, key)?)
    }

    async fn commit_flake(
        &self,
        current: &SnowFlake,
        prev_etag: Option<String>,
        mut next: SnowFlake,
    ) -> StorageResult<SnowFlake> {
        debug_assert_eq!(next.generation, current.generation + 1);
        let snapshot = next.clone();
        let snapshot_bytes = snapshot.canonical_bytes()?;
        let snapshot_digest = sha256_bytes(&snapshot_bytes);
        let history_key = FlakeHistoryKey::new(next.generation, snapshot_digest.clone());
        self.put_immutable_bytes(
            history_key.as_str(),
            Bytes::from(snapshot_bytes),
            "application/json",
            &snapshot_digest,
        )
        .await?;

        let timestamp = next.updated_at;
        next.record_history_entry(
            FlakeHistoryEntry {
                generation: next.generation,
                flake_key: history_key,
                timestamp,
            },
            self.flake_config.history_retention,
        );

        let active_bytes = next.canonical_bytes()?;
        let condition = match prev_etag {
            Some(etag) => PutCondition::IfMatch(etag),
            None => PutCondition::IfNoneMatchStar,
        };
        self.put_mutable_bytes(
            ACTIVE_FLAKE_KEY,
            Bytes::from(active_bytes),
            "application/json",
            condition,
        )
        .await?;
        Ok(next)
    }

    fn check_generation(expected: u64, current: &SnowFlake) -> StorageResult<()> {
        if current.generation != expected {
            return Err(StorageError::GenerationConflict {
                expected,
                actual: current.generation,
            });
        }
        Ok(())
    }

    /// Pin or update a tree in the active flake.
    pub async fn pin_tree(
        &self,
        tree_id: &str,
        expected_generation: u64,
        tree_key: TreeKey,
    ) -> StorageResult<SnowFlake> {
        let _guard = self.flake_lock.lock().await;
        let (current, etag) = self.load_active_flake_for_mutation().await?;
        Self::check_generation(expected_generation, &current)?;
        if self.store.head_object(tree_key.as_str()).await?.is_none() {
            return Err(StorageError::MissingDependency(format!(
                "tree {}",
                tree_key.as_str()
            )));
        }
        let tree = self.get_tree(&tree_key).await?;
        let roots: Vec<SnowPath> = tree.entries.values().cloned().collect();
        self.verify_closure_dependencies(&roots).await?;
        let now = self.current_time();
        let generation = current.generation + 1;
        let mut next = current.clone();
        next.generation = generation;
        next.updated_at = now;
        let entry = PinnedTreeHistory {
            generation,
            tree_key: tree_key.clone(),
            timestamp: now,
        };
        match next.pinned_trees.get_mut(tree_id) {
            Some(existing) => {
                existing.generation = generation;
                existing.tree_key = tree_key;
                existing.history.push(entry);
            }
            None => {
                next.pinned_trees.insert(
                    tree_id.to_string(),
                    PinnedTree {
                        generation,
                        tree_key,
                        history: vec![entry],
                    },
                );
            }
        }
        self.commit_flake(&current, etag, next).await
    }

    /// Unpin a tree from the active flake.
    pub async fn unpin_tree(
        &self,
        tree_id: &str,
        expected_generation: u64,
    ) -> StorageResult<SnowFlake> {
        let _guard = self.flake_lock.lock().await;
        let (current, etag) = self.load_active_flake_for_mutation().await?;
        Self::check_generation(expected_generation, &current)?;
        let now = self.current_time();
        let mut next = current.clone();
        next.generation = current.generation + 1;
        next.updated_at = now;
        if next.pinned_trees.remove(tree_id).is_none() {
            return Err(StorageError::NotFound(format!("pinned tree {tree_id}")));
        }
        self.commit_flake(&current, etag, next).await
    }

    /// Directly pin a snow object in the active flake.
    pub async fn pin_object(
        &self,
        snow_path: SnowPath,
        expected_generation: u64,
    ) -> StorageResult<SnowFlake> {
        let _guard = self.flake_lock.lock().await;
        let (current, etag) = self.load_active_flake_for_mutation().await?;
        Self::check_generation(expected_generation, &current)?;
        if self.store.head_object(&snow_path.s3_key()).await?.is_none() {
            return Err(StorageError::MissingDependency(format!(
                "object {}",
                snow_path.as_str()
            )));
        }
        self.verify_closure_dependencies(std::slice::from_ref(&snow_path))
            .await?;
        let now = self.current_time();
        let mut next = current.clone();
        next.generation = current.generation + 1;
        next.updated_at = now;
        next.pinned_objects
            .insert(snow_path, PinnedObject { pinned_at: now });
        self.commit_flake(&current, etag, next).await
    }

    /// Unpin a directly pinned snow object from the active flake.
    pub async fn unpin_object(
        &self,
        snow_path: &SnowPath,
        expected_generation: u64,
    ) -> StorageResult<SnowFlake> {
        let _guard = self.flake_lock.lock().await;
        let (current, etag) = self.load_active_flake_for_mutation().await?;
        Self::check_generation(expected_generation, &current)?;
        let now = self.current_time();
        let mut next = current.clone();
        next.generation = current.generation + 1;
        next.updated_at = now;
        if next.pinned_objects.remove(snow_path).is_none() {
            return Err(StorageError::NotFound(format!(
                "pinned object {}",
                snow_path.as_str()
            )));
        }
        self.commit_flake(&current, etag, next).await
    }

    /// Roll the active flake back to a retained historical generation.
    pub async fn rollback_flake(
        &self,
        expected_generation: u64,
        target_generation: u64,
    ) -> StorageResult<SnowFlake> {
        let _guard = self.flake_lock.lock().await;
        let (current, etag) = self.load_active_flake_for_mutation().await?;
        Self::check_generation(expected_generation, &current)?;
        let retained = self.retained_history_entries(&current);
        let entry = retained
            .iter()
            .find(|entry| entry.generation == target_generation)
            .cloned()
            .ok_or_else(|| {
                StorageError::NotFound(format!("flake generation {target_generation}"))
            })?;
        let historical = self.get_historical_flake(&entry.flake_key).await?;
        let now = self.current_time();
        let mut next = current.clone();
        next.generation = current.generation + 1;
        next.updated_at = now;
        next.pinned_trees = historical.pinned_trees;
        next.pinned_objects = historical.pinned_objects;
        self.commit_flake(&current, etag, next).await
    }

    // ---------------------------------------------------------------------
    // DAG queries
    // ---------------------------------------------------------------------

    /// Compute the verified transitive closure of a manifest root.
    pub async fn compute_closure(&self, root: &SnowPath) -> StorageResult<ClosureResult> {
        let roots = vec![root.clone()];
        let loaded = self.preload_manifests(&roots, false).await?;
        let result = core_compute_closure(&roots, |path| {
            loaded.get(path).cloned().ok_or(CoreError::Validation)
        });
        result.map_err(StorageError::Core)
    }

    /// Compute direct referrers of `target` across active Flake roots.
    pub async fn compute_referrers(&self, target: &SnowPath) -> StorageResult<BTreeSet<SnowPath>> {
        let Some((active, _etag)) = self.load_flake_optional().await? else {
            return Ok(BTreeSet::new());
        };
        let (direct_objects, _trees) = self
            .root_direct_objects(std::slice::from_ref(&active))
            .await?;
        if direct_objects.is_empty() {
            return Ok(BTreeSet::new());
        }
        let roots: Vec<SnowPath> = direct_objects.into_iter().collect();
        let loaded = self.preload_manifests(&roots, false).await?;
        Ok(core_compute_referrers(target, &loaded))
    }

    /// Return all live snow paths reachable from active and retained roots.
    pub async fn live_snow_paths(&self) -> StorageResult<BTreeSet<SnowPath>> {
        let (_active, _history, flakes) = self.load_root_flakes_detailed().await?;
        let (direct_objects, _trees) = self.root_direct_objects(&flakes).await?;
        if direct_objects.is_empty() {
            return Ok(BTreeSet::new());
        }
        let (objects, _blobs) = self.collect_reachable_manifests(&direct_objects).await?;
        Ok(objects)
    }
}
