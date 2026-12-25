//! High-level SnowStor storage facade over an [`ObjectStore`].

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use base64::Engine as _;
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use snowstor_core::{
    check_acyclic, compute_ancestor_cascade_order, compute_closure as core_compute_closure,
    compute_referrers as core_compute_referrers, sha256_base64, sha256_bytes, AppConfig, BlobKey,
    ClosureResult, ConditionalWriteMode, CoreError, FlakeConfig, FlakeHistoryEntry,
    FlakeHistoryKey, FsTree, FsTreeHeader, GcConfig, Manifest, PinnedObject, PinnedTree,
    PinnedTreeHistory, Sha256Hex, SnowFlake, SnowPath, TreeDiff, TreeKey, ACTIVE_FLAKE_KEY,
    MAX_DAG_DEPTH, MAX_DAG_NODES,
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
/// Default in-memory staging buffer size before flushing a `.uploads/` part.
pub const DEFAULT_STAGE_CHUNK_BYTES: usize = 8 * 1024 * 1024;

/// Injectable clock function type.
pub type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

/// A single staged `.uploads/<uuid>/part-*` object with its verified length and
/// SHA-256 digest, used to detect mutation between staging and replay.
#[derive(Debug, Clone)]
struct StagedPart {
    key: String,
    size: u64,
    sha256: [u8; 32],
}

/// RAII guard registering an in-flight upload protection in `SnowStore`'s
/// active set so concurrent GC never sweeps staging parts or final targets.
///
/// A protection entry ending in `/` covers every key under that part prefix;
/// any other entry protects exactly that staging key.
struct ActiveUploadGuard {
    active_uploads: Arc<Mutex<HashSet<String>>>,
    protected: String,
}

impl Drop for ActiveUploadGuard {
    fn drop(&mut self) {
        let mut active = self
            .active_uploads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        active.remove(&self.protected);
    }
}

/// Intermediate staging result before the active-upload guard is attached.
enum RawStagedPayload {
    /// Small payload that fit within one `stage_chunk_bytes` buffer.
    Inline {
        bytes: Bytes,
        digest_bytes: Vec<u8>,
        size: u64,
    },
    /// Large payload split into sequential `.uploads/<uuid>/part-*` objects.
    S3Parts {
        parts: Vec<StagedPart>,
        digest_bytes: Vec<u8>,
        size: u64,
    },
}

/// Payload staged for a blob commit, either held inline in memory or spilled to
/// immutable `.uploads/<uuid>/part-*` S3 staging objects.
enum StagedPayload {
    /// Small payload that fit within one `stage_chunk_bytes` buffer.
    Inline {
        bytes: Bytes,
        digest_bytes: Vec<u8>,
        size: u64,
    },
    /// Large payload split into sequential `.uploads/<uuid>/part-*` objects.
    S3Parts {
        parts: Vec<StagedPart>,
        digest_bytes: Vec<u8>,
        size: u64,
        /// Keeps the upload prefix visible to GC until cleanup completes.
        guard: ActiveUploadGuard,
    },
}

/// Read one staged part, enforcing both its recorded byte length and SHA-256
/// digest before returning its bytes for replay.
async fn read_and_verify_staged_part(
    store: &Arc<dyn ObjectStore>,
    part: &StagedPart,
) -> StorageResult<Bytes> {
    let response = store.get_object_stream(&part.key).await?;
    let mut stream = response.body;
    let mut buffer = Vec::new();
    let mut hasher = Sha256::new();
    let mut total: u64 = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        total = total.checked_add(chunk.len() as u64).ok_or_else(|| {
            StorageError::IntegrityMismatch {
                key: part.key.clone(),
                expected: hex::encode(part.sha256),
                actual: "length overflow".to_string(),
            }
        })?;
        hasher.update(&chunk);
        if total > part.size {
            return Err(StorageError::IntegrityMismatch {
                key: part.key.clone(),
                expected: hex::encode(part.sha256),
                actual: hex::encode(hasher.finalize()),
            });
        }
        buffer.extend_from_slice(&chunk);
    }
    let actual = hasher.finalize();
    if total != part.size || actual.as_slice() != part.sha256.as_slice() {
        return Err(StorageError::IntegrityMismatch {
            key: part.key.clone(),
            expected: hex::encode(part.sha256),
            actual: hex::encode(actual),
        });
    }
    Ok(Bytes::from(buffer))
}

/// Stream the concatenation of already-staged S3 objects in order, verifying
/// every part's length and SHA-256 digest before yielding its bytes and
/// enforcing that the total matches `expected_total_size`.
fn concatenated_part_stream(
    store: Arc<dyn ObjectStore>,
    parts: Vec<StagedPart>,
    expected_total_size: u64,
) -> ByteStream {
    struct State {
        store: Arc<dyn ObjectStore>,
        parts: VecDeque<StagedPart>,
        total: u64,
        failed: bool,
    }
    Box::pin(futures::stream::unfold(
        State {
            store,
            parts: VecDeque::from(parts),
            total: 0,
            failed: false,
        },
        move |mut state| async move {
            if state.failed {
                return None;
            }
            let Some(part) = state.parts.pop_front() else {
                if state.total != expected_total_size {
                    state.failed = true;
                    return Some((
                        Err(StorageError::IntegrityMismatch {
                            key: "staged-upload".to_string(),
                            expected: expected_total_size.to_string(),
                            actual: state.total.to_string(),
                        }),
                        state,
                    ));
                }
                return None;
            };
            match read_and_verify_staged_part(&state.store, &part).await {
                Ok(bytes) => match state.total.checked_add(bytes.len() as u64) {
                    Some(next_total) if next_total <= expected_total_size => {
                        state.total = next_total;
                        Some((Ok(bytes), state))
                    }
                    _ => {
                        state.failed = true;
                        Some((
                            Err(StorageError::IntegrityMismatch {
                                key: part.key.clone(),
                                expected: expected_total_size.to_string(),
                                actual: format!("exceeds {expected_total_size} bytes"),
                            }),
                            state,
                        ))
                    }
                },
                Err(err) => {
                    state.failed = true;
                    Some((Err(err), state))
                }
            }
        },
    ))
}

/// Map a persisted-object canonical/parse failure (after any raw digest check
/// has already succeeded) to [`StorageError::IntegrityMismatch`] so callers
/// observe corrupted persisted data as an integrity failure.
fn map_persisted_parse_error(key: &str, expected: &str, err: CoreError) -> StorageError {
    match &err {
        CoreError::Config => StorageError::Core(err),
        _ => StorageError::IntegrityMismatch {
            key: key.to_string(),
            expected: expected.to_string(),
            actual: err.to_string(),
        },
    }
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

/// Result of an ancestor cascade derivation for an updated snow object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CascadeUpdateResult {
    /// The previous snow path that was updated.
    pub old_path: SnowPath,
    /// The new snow path derived from the updated manifest.
    pub new_path: SnowPath,
    /// Newly derived ancestor manifests (`old_ancestor -> new_ancestor`),
    /// excluding the direct `old_path -> new_path` replacement.
    pub derived_objects: BTreeMap<SnowPath, SnowPath>,
    /// Newly persisted tree keys for trees whose entries were rewritten.
    pub updated_trees: BTreeMap<String, TreeKey>,
    /// The committed active flake after the cascade (or the unchanged active
    /// flake when `new_path == old_path`).
    pub flake: SnowFlake,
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
    /// Maximum in-memory staging buffer before flushing a `.uploads/` part.
    pub stage_chunk_bytes: usize,
    /// Active upload protections: `.uploads/<uuid>/` part prefixes and exact
    /// `.uploads/<uuid>` staging target keys currently in flight.
    active_uploads: Arc<Mutex<HashSet<String>>>,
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
            stage_chunk_bytes: DEFAULT_STAGE_CHUNK_BYTES,
            active_uploads: Arc::new(Mutex::new(HashSet::new())),
        }
    }

    /// Register an in-flight upload protection entry and return an RAII guard
    /// that removes it after the protected operation completes.
    fn begin_active_upload_entry(&self, protected: String) -> ActiveUploadGuard {
        let mut active = self
            .active_uploads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        active.insert(protected.clone());
        ActiveUploadGuard {
            active_uploads: Arc::clone(&self.active_uploads),
            protected,
        }
    }

    /// Register an in-flight `.uploads/<uuid>/` part prefix and return an RAII
    /// guard that removes it after staging cleanup completes.
    fn begin_active_upload(&self, upload_id: &str) -> ActiveUploadGuard {
        self.begin_active_upload_entry(format!("{UPLOADS_PREFIX}{upload_id}/"))
    }

    /// Register an exact `.uploads/<uuid>` staging target key and return an RAII
    /// guard that keeps it protected from concurrent GC until dropped.
    fn begin_active_staging_key(&self, key: &str) -> ActiveUploadGuard {
        self.begin_active_upload_entry(key.to_string())
    }

    /// Snapshot the upload protection entries (`.uploads/<uuid>/` prefixes and
    /// exact `.uploads/<uuid>` target keys) currently in flight.
    pub(crate) fn active_upload_protections(&self) -> Vec<String> {
        let active = self
            .active_uploads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        active.iter().cloned().collect()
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

    /// Builder: set the in-memory staging chunk size (minimum 1 byte).
    pub fn with_stage_chunk_bytes(mut self, bytes: usize) -> Self {
        self.stage_chunk_bytes = bytes.max(1);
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

    /// Ensure an explicit generation-0 active `meta/snow.flake` exists before
    /// the first archive object is admitted.
    ///
    /// A brand-new, completely empty archive gets an explicit generation-0
    /// flake written with `If-None-Match: *`. If `meta/snow.flake` is missing
    /// while any archive data or history already exists, this fails closed with
    /// [`StorageError::MissingActiveFlake`] instead of silently reinitializing.
    async fn ensure_active_flake_initialized(&self) -> StorageResult<()> {
        if self.store.head_object(ACTIVE_FLAKE_KEY).await?.is_some() {
            return Ok(());
        }
        let _guard = self.flake_lock.lock().await;
        if self.store.head_object(ACTIVE_FLAKE_KEY).await?.is_some() {
            return Ok(());
        }
        if self.archive_prefixes_have_objects().await? {
            return Err(StorageError::MissingActiveFlake(
                "active meta/snow.flake is missing while archive data or history exists"
                    .to_string(),
            ));
        }
        let empty = SnowFlake::empty(self.current_time());
        let bytes = empty.canonical_bytes()?;
        match self
            .put_mutable_bytes(
                ACTIVE_FLAKE_KEY,
                Bytes::from(bytes),
                "application/json",
                PutCondition::IfNoneMatchStar,
            )
            .await
        {
            Ok(_) | Err(StorageError::PreconditionFailed(_)) => Ok(()),
            Err(err) => Err(err),
        }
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
            return Err(StorageError::UploadDigestMismatch {
                key: key.s3_key(),
                expected: key.hex().to_string(),
                actual: actual.as_str().to_string(),
            });
        }
        let size = data.len() as u64;
        self.ensure_active_flake_initialized().await?;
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
    ///
    /// Payloads larger than `stage_chunk_bytes` are staged as immutable
    /// `.uploads/<uuid>/part-*` S3 objects (never local `/tmp`) and committed
    /// by streaming the parts back in order.
    pub async fn put_blob_with_key_stream<S>(
        &self,
        key: &BlobKey,
        stream: S,
        max_bytes: Option<u64>,
    ) -> StorageResult<BlobUploadResult>
    where
        S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
    {
        self.ensure_active_flake_initialized().await?;
        let staged = self.stage_stream_to_s3(stream, max_bytes).await?;
        let size = match &staged {
            StagedPayload::Inline { size, .. } | StagedPayload::S3Parts { size, .. } => *size,
        };
        let deduplicated = self.commit_staged_blob(key, staged).await?;
        Ok(BlobUploadResult {
            blob_key: key.clone(),
            size,
            deduplicated,
        })
    }

    async fn cleanup_staged_parts(&self, parts: &[StagedPart]) {
        for part in parts {
            if let Err(err) = self.cleanup_staging(&part.key).await {
                tracing::warn!(
                    key = %part.key,
                    error = %err,
                    "failed to clean up staging object"
                );
            }
        }
    }

    async fn stage_stream_to_s3<S>(
        &self,
        mut stream: S,
        max_bytes: Option<u64>,
    ) -> StorageResult<StagedPayload>
    where
        S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
    {
        let upload_id = Uuid::new_v4().to_string();
        let guard = self.begin_active_upload(&upload_id);
        let mut staged_parts: Vec<StagedPart> = Vec::new();
        match self
            .stage_stream_to_s3_inner(&upload_id, &mut stream, max_bytes, &mut staged_parts)
            .await
        {
            Ok(RawStagedPayload::Inline {
                bytes,
                digest_bytes,
                size,
            }) => Ok(StagedPayload::Inline {
                bytes,
                digest_bytes,
                size,
            }),
            Ok(RawStagedPayload::S3Parts {
                parts,
                digest_bytes,
                size,
            }) => Ok(StagedPayload::S3Parts {
                parts,
                digest_bytes,
                size,
                guard,
            }),
            Err(err) => {
                self.cleanup_staged_parts(&staged_parts).await;
                Err(err)
            }
        }
    }

    async fn stage_stream_to_s3_inner<S>(
        &self,
        upload_id: &str,
        stream: &mut S,
        max_bytes: Option<u64>,
        staged_parts: &mut Vec<StagedPart>,
    ) -> StorageResult<RawStagedPayload>
    where
        S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
    {
        let chunk_limit = self.stage_chunk_bytes.max(1);
        let mut hasher = Sha256::new();
        let mut total_size: u64 = 0;
        let mut buffer: Vec<u8> = Vec::new();
        let mut part_index: usize = 0;

        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            let chunk_len = chunk.len() as u64;
            if let Some(limit) = max_bytes {
                let exceeded = match total_size.checked_add(chunk_len) {
                    Some(total) => total > limit,
                    None => true,
                };
                if exceeded {
                    return Err(StorageError::PayloadTooLarge { limit });
                }
            }
            total_size = total_size
                .checked_add(chunk_len)
                .ok_or_else(|| StorageError::InvalidState("upload size overflow".to_string()))?;
            hasher.update(&chunk);

            let mut offset = 0usize;
            while offset < chunk.len() {
                if buffer.len() == chunk_limit {
                    self.flush_staging_part(upload_id, &mut part_index, &mut buffer, staged_parts)
                        .await?;
                }
                let space = chunk_limit - buffer.len();
                let take = space.min(chunk.len() - offset);
                buffer.extend_from_slice(&chunk[offset..offset + take]);
                offset += take;
            }
        }

        let digest_bytes = hasher.finalize().to_vec();
        if staged_parts.is_empty() {
            return Ok(RawStagedPayload::Inline {
                bytes: Bytes::from(buffer),
                digest_bytes,
                size: total_size,
            });
        }
        if !buffer.is_empty() {
            self.flush_staging_part(upload_id, &mut part_index, &mut buffer, staged_parts)
                .await?;
        }
        Ok(RawStagedPayload::S3Parts {
            parts: std::mem::take(staged_parts),
            digest_bytes,
            size: total_size,
        })
    }

    async fn flush_staging_part(
        &self,
        upload_id: &str,
        part_index: &mut usize,
        buffer: &mut Vec<u8>,
        staged_parts: &mut Vec<StagedPart>,
    ) -> StorageResult<()> {
        let part_key = format!("{UPLOADS_PREFIX}{upload_id}/part-{:08}", *part_index);
        let body = Bytes::from(std::mem::take(buffer));
        let size = body.len() as u64;
        let digest = Sha256::digest(&body);
        let mut sha256 = [0u8; 32];
        sha256.copy_from_slice(&digest);
        // Register the part for cleanup BEFORE the PUT so an ambiguous PUT
        // failure (object persisted but transport error returned) still
        // triggers cleanup of this key.
        staged_parts.push(StagedPart {
            key: part_key.clone(),
            size,
            sha256,
        });
        let checksum = Some(sha256_base64(&body));
        let (condition, checksum) = self
            .prepare_put(&part_key, PutCondition::Unconditional, checksum)
            .await?;
        let request = PutObjectRequest {
            key: part_key,
            body,
            content_type: Some("application/octet-stream".to_string()),
            checksum_sha256_b64: checksum,
            condition,
        };
        self.store.put_object(request).await?;
        *part_index += 1;
        Ok(())
    }

    async fn commit_staged_blob(
        &self,
        key: &BlobKey,
        staged: StagedPayload,
    ) -> StorageResult<bool> {
        let (digest_bytes, size, parts, inline_bytes, _guard) = match staged {
            StagedPayload::Inline {
                bytes,
                digest_bytes,
                size,
            } => (digest_bytes, size, Vec::new(), Some(bytes), None),
            StagedPayload::S3Parts {
                parts,
                digest_bytes,
                size,
                guard,
            } => (digest_bytes, size, parts, None, Some(guard)),
        };
        let actual_hex = hex::encode(&digest_bytes);
        if actual_hex != key.hex() {
            self.cleanup_staged_parts(&parts).await;
            return Err(StorageError::UploadDigestMismatch {
                key: key.s3_key(),
                expected: key.hex().to_string(),
                actual: actual_hex,
            });
        }
        if let Err(err) = self.ensure_active_flake_initialized().await {
            self.cleanup_staged_parts(&parts).await;
            return Err(err);
        }
        match inline_bytes {
            Some(bytes) => {
                self.put_immutable_bytes(
                    &key.s3_key(),
                    bytes,
                    "application/octet-stream",
                    key.digest(),
                )
                .await
            }
            None => {
                let result = self
                    .commit_staged_parts(key, &parts, &digest_bytes, size)
                    .await;
                self.cleanup_staged_parts(&parts).await;
                result
            }
        }
    }

    async fn commit_staged_parts(
        &self,
        key: &BlobKey,
        parts: &[StagedPart],
        digest_bytes: &[u8],
        size: u64,
    ) -> StorageResult<bool> {
        if self.head_blob(key).await?.is_some() {
            return match self.verify_blob_integrity(key).await? {
                Some(_) => Ok(true),
                None => Err(StorageError::NotFound(key.s3_key())),
            };
        }
        let checksum_b64 = base64::engine::general_purpose::STANDARD.encode(digest_bytes);
        let s3_key = key.s3_key();
        let (condition, checksum) = self
            .prepare_put(&s3_key, PutCondition::IfNoneMatchStar, Some(checksum_b64))
            .await?;
        let request = PutObjectStreamRequest {
            key: s3_key.clone(),
            body: concatenated_part_stream(Arc::clone(&self.store), parts.to_vec(), size),
            content_length: size,
            content_sha256_hex: key.hex().to_string(),
            content_type: Some("application/octet-stream".to_string()),
            checksum_sha256_b64: checksum,
            condition,
        };
        match self.store.put_object_stream(request).await {
            Ok(_) => Ok(false),
            Err(StorageError::PreconditionFailed(_)) => {
                match self.verify_blob_integrity(key).await? {
                    Some(_) => Ok(true),
                    None => Err(StorageError::NotFound(s3_key)),
                }
            }
            Err(err) => Err(err),
        }
    }

    /// Stage a non-seekable stream in S3 `.uploads/` parts, hash it
    /// incrementally, enforce `max_bytes`, and commit it to object storage.
    pub async fn put_blob_stream_bounded<S>(
        &self,
        stream: S,
        max_bytes: Option<u64>,
    ) -> StorageResult<BlobUploadResult>
    where
        S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
    {
        self.ensure_active_flake_initialized().await?;
        let staged = self.stage_stream_to_s3(stream, max_bytes).await?;
        let digest_bytes = match &staged {
            StagedPayload::Inline { digest_bytes, .. }
            | StagedPayload::S3Parts { digest_bytes, .. } => digest_bytes,
        };
        let digest_hex = hex::encode(digest_bytes);
        let key = BlobKey::parse(&format!("sha256-{digest_hex}"))?;
        let size = match &staged {
            StagedPayload::Inline { size, .. } | StagedPayload::S3Parts { size, .. } => *size,
        };
        let deduplicated = self.commit_staged_blob(&key, staged).await?;
        Ok(BlobUploadResult {
            blob_key: key,
            size,
            deduplicated,
        })
    }

    /// Stage a non-seekable stream in S3 `.uploads/` parts, hash it, and commit it.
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
        let target_guard = self.begin_active_staging_key(&key);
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
        drop(target_guard);
        Ok(key)
    }

    /// Stage a stream and upload it to a unique `.uploads/<uuid>` staging key.
    ///
    /// Large payloads are staged in `.uploads/<uuid>/part-*` S3 objects and
    /// then concatenated into a single `.uploads/<uuid>` object before the
    /// temporary parts are cleaned up. No local disk is used.
    pub async fn stage_upload_stream<S>(&self, stream: S) -> StorageResult<String>
    where
        S: futures::Stream<Item = Result<Bytes, StorageError>> + Send + Unpin,
    {
        let staged = self.stage_stream_to_s3(stream, None).await?;
        match staged {
            StagedPayload::Inline {
                bytes,
                digest_bytes,
                size: _,
            } => {
                let key = format!("{UPLOADS_PREFIX}{}", Uuid::new_v4());
                let target_guard = self.begin_active_staging_key(&key);
                let checksum =
                    Some(base64::engine::general_purpose::STANDARD.encode(&digest_bytes));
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
                drop(target_guard);
                Ok(key)
            }
            StagedPayload::S3Parts {
                parts,
                digest_bytes,
                size,
                guard,
            } => {
                let key = format!("{UPLOADS_PREFIX}{}", Uuid::new_v4());
                let target_guard = self.begin_active_staging_key(&key);
                let result = self
                    .commit_concatenated_staging(&key, &parts, &digest_bytes, size)
                    .await;
                self.cleanup_staged_parts(&parts).await;
                drop(guard);
                result?;
                drop(target_guard);
                Ok(key)
            }
        }
    }

    async fn commit_concatenated_staging(
        &self,
        key: &str,
        parts: &[StagedPart],
        digest_bytes: &[u8],
        size: u64,
    ) -> StorageResult<()> {
        let checksum = Some(base64::engine::general_purpose::STANDARD.encode(digest_bytes));
        let (condition, checksum) = self
            .prepare_put(key, PutCondition::Unconditional, checksum)
            .await?;
        let request = PutObjectStreamRequest {
            key: key.to_string(),
            body: concatenated_part_stream(Arc::clone(&self.store), parts.to_vec(), size),
            content_length: size,
            content_sha256_hex: hex::encode(digest_bytes),
            content_type: Some("application/octet-stream".to_string()),
            checksum_sha256_b64: checksum,
            condition,
        };
        self.store.put_object_stream(request).await?;
        Ok(())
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
        Manifest::from_verified_snow_path(&response.body, snow_path)
            .map_err(|err| map_persisted_parse_error(&key, snow_path.as_str(), err))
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
        self.ensure_active_flake_initialized().await?;
        let (result, _loaded) = self
            .put_manifest_with_known_graph(manifest, BTreeMap::new())
            .await?;
        Ok(result)
    }

    /// Validate and persist a manifest, reusing `known` manifests instead of
    /// re-fetching them from S3. Any referenced manifests absent from `known`
    /// are loaded (bounded by [`MAX_DAG_NODES`]/[`MAX_DAG_DEPTH`]) so the
    /// returned map is the complete reachable closure including the new
    /// manifest.
    async fn put_manifest_with_known_graph(
        &self,
        manifest: &Manifest,
        mut known: BTreeMap<SnowPath, Manifest>,
    ) -> StorageResult<(ManifestPutResult, BTreeMap<SnowPath, Manifest>)> {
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

        known.insert(snow_path.clone(), manifest.clone());
        let mut queued = HashSet::new();
        let mut queue = VecDeque::new();
        for child in manifest.referenced_objects() {
            if known.contains_key(&child) {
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
            .load_manifests_bounded(known, queue, queued, true)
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

        Ok((
            ManifestPutResult {
                snow_path,
                digest,
                manifest_key,
                deduplicated,
            },
            loaded,
        ))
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
        self.ensure_active_flake_initialized().await?;
        self.put_tree_inner(tree).await
    }

    /// Persist an immutable `FsTree` snapshot without re-initializing the
    /// active flake (callers must already hold `flake_lock` or have ensured it).
    async fn put_tree_inner(&self, tree: &FsTree) -> StorageResult<TreePutResult> {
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

    /// Fetch the exact persisted bytes of an `FsTree` snapshot and verify them
    /// against the tree key digest and canonical tree format.
    pub async fn get_tree_persisted_bytes(&self, tree_key: &TreeKey) -> StorageResult<Bytes> {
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
        FsTree::from_verified_bytes(&response.body, tree_key)
            .map_err(|err| map_persisted_parse_error(key, key, err))?;
        Ok(response.body)
    }

    /// Fetch and verify an `FsTree` snapshot.
    pub async fn get_tree(&self, tree_key: &TreeKey) -> StorageResult<FsTree> {
        let bytes = self.get_tree_persisted_bytes(tree_key).await?;
        FsTree::from_verified_bytes(&bytes, tree_key)
            .map_err(|err| map_persisted_parse_error(tree_key.as_str(), tree_key.as_str(), err))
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
                let flake = SnowFlake::from_bytes(&response.body).map_err(|err| {
                    map_persisted_parse_error(ACTIVE_FLAKE_KEY, ACTIVE_FLAKE_KEY, err)
                })?;
                Ok(Some((flake, response.etag)))
            }
            Err(StorageError::NotFound(_)) => Ok(None),
            Err(err) => Err(err),
        }
    }

    /// Load the active flake, treating only a genuinely uninitialized archive
    /// as an empty generation-0 flake.
    ///
    /// If `meta/snow.flake` is missing while any historical flake object
    /// exists, fail closed rather than silently treating the archive as empty.
    async fn load_active_flake_or_empty(&self) -> StorageResult<(SnowFlake, Option<String>)> {
        match self.load_flake_optional().await? {
            Some(found) => Ok(found),
            None => {
                if self.archive_prefixes_have_objects().await? {
                    return Err(StorageError::MissingActiveFlake(
                        "active meta/snow.flake is missing while archive data or history exists"
                            .to_string(),
                    ));
                }
                Ok((SnowFlake::empty(self.current_time()), None))
            }
        }
    }

    /// Load the active flake for a mutating operation.
    async fn load_active_flake_for_mutation(&self) -> StorageResult<(SnowFlake, Option<String>)> {
        self.load_active_flake_or_empty().await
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

    /// Fetch the active `SnowFlake` and its ETag, or an empty generation-0
    /// flake only for a genuinely uninitialized archive.
    pub async fn get_flake(&self) -> StorageResult<(SnowFlake, Option<String>)> {
        self.load_active_flake_or_empty().await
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
        SnowFlake::from_verified_history_bytes(&response.body, key)
            .map_err(|err| map_persisted_parse_error(key_str, key_str, err))
    }

    async fn commit_flake(
        &self,
        current: &SnowFlake,
        prev_etag: Option<String>,
        mut next: SnowFlake,
    ) -> StorageResult<SnowFlake> {
        debug_assert_eq!(next.generation, current.generation + 1);
        // Construct both the immutable historical snapshot and the final active
        // `next` flake (with this generation's history entry already applied)
        // and validate both before writing either to S3.
        let snapshot = next.clone();
        let snapshot_bytes = snapshot.canonical_bytes()?;
        let snapshot_digest = sha256_bytes(&snapshot_bytes);
        let history_key = FlakeHistoryKey::new(next.generation, snapshot_digest.clone());
        let timestamp = next.updated_at;
        next.record_history_entry(
            FlakeHistoryEntry {
                generation: next.generation,
                flake_key: history_key.clone(),
                timestamp,
            },
            self.flake_config.history_retention,
        );
        snapshot.validate()?;
        next.validate()?;
        self.put_immutable_bytes(
            history_key.as_str(),
            Bytes::from(snapshot_bytes),
            "application/json",
            &snapshot_digest,
        )
        .await?;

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
        if tree_id.is_empty() {
            return Err(StorageError::Core(CoreError::Validation));
        }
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
                existing.record_history_entry(entry, self.flake_config.history_retention);
            }
            None => {
                let mut pinned = PinnedTree {
                    generation,
                    tree_key,
                    history: Vec::new(),
                };
                pinned.record_history_entry(entry, self.flake_config.history_retention);
                next.pinned_trees.insert(tree_id.to_string(), pinned);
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

    /// Derive and commit an ancestor cascade after updating a snow object.
    ///
    /// The new manifest is persisted first, then every active manifest that
    /// directly or transitively references `old_path` is rewritten bottom-up to
    /// reference the new child. Any target tree containing a replaced root is
    /// snapshotted as a new immutable `FsTree` (with `parent_id` pointing at the
    /// previous immutable `TreeKey`), and the active `SnowFlake` is advanced by
    /// one generation atomically under the flake lock.
    ///
    /// `derived_objects` contains only newly derived ancestors and excludes the
    /// direct `old_path -> new_path` mapping.
    pub async fn derive_object_cascade(
        &self,
        old_path: &SnowPath,
        new_manifest: &Manifest,
        expected_generation: u64,
        tree_ids: Option<&[String]>,
    ) -> StorageResult<CascadeUpdateResult> {
        new_manifest.validate()?;
        let new_path = new_manifest.snow_path()?;

        let _guard = self.flake_lock.lock().await;
        let (current, etag) = self.load_active_flake_for_mutation().await?;
        Self::check_generation(expected_generation, &current)?;

        let target_tree_ids: BTreeSet<String> = match tree_ids {
            Some(ids) => {
                for tree_id in ids {
                    if !current.pinned_trees.contains_key(tree_id) {
                        return Err(StorageError::NotFound(format!("pinned tree {tree_id}")));
                    }
                }
                ids.iter().cloned().collect()
            }
            None => current.pinned_trees.keys().cloned().collect(),
        };

        let mut target_trees: BTreeMap<String, (TreeKey, FsTree)> = BTreeMap::new();
        for tree_id in &target_tree_ids {
            let pinned = current
                .pinned_trees
                .get(tree_id)
                .ok_or_else(|| StorageError::NotFound(format!("pinned tree {tree_id}")))?;
            let tree = self.get_tree(&pinned.tree_key).await?;
            target_trees.insert(tree_id.clone(), (pinned.tree_key.clone(), tree));
        }

        let mut root_set: BTreeSet<SnowPath> = BTreeSet::new();
        for (_, tree) in target_trees.values() {
            for snow_path in tree.entries.values() {
                root_set.insert(snow_path.clone());
            }
        }
        if tree_ids.is_none() {
            for snow_path in current.pinned_objects.keys() {
                root_set.insert(snow_path.clone());
            }
        }
        let roots: Vec<SnowPath> = root_set.into_iter().collect();
        let loaded = self.preload_manifests(&roots, false).await?;
        if !loaded.contains_key(old_path) {
            return Err(StorageError::NotFound(format!(
                "active object {}",
                old_path.as_str()
            )));
        }

        let ancestors = if new_path == *old_path {
            Vec::new()
        } else {
            compute_ancestor_cascade_order(old_path, &loaded)?
        };
        let (new_put, mut known) = self
            .put_manifest_with_known_graph(new_manifest, loaded)
            .await?;
        debug_assert_eq!(new_put.snow_path, new_path);
        if new_path == *old_path {
            return Ok(CascadeUpdateResult {
                old_path: old_path.clone(),
                new_path,
                derived_objects: BTreeMap::new(),
                updated_trees: BTreeMap::new(),
                flake: current,
            });
        }

        let mut replacements: BTreeMap<SnowPath, SnowPath> = BTreeMap::new();
        replacements.insert(old_path.clone(), new_path.clone());
        let mut derived_objects: BTreeMap<SnowPath, SnowPath> = BTreeMap::new();

        for old_ancestor in ancestors {
            let mut ancestor_manifest = known.get(&old_ancestor).cloned().ok_or_else(|| {
                StorageError::InvalidState(format!(
                    "ancestor {} missing from loaded manifests",
                    old_ancestor.as_str()
                ))
            })?;
            for child_path in ancestor_manifest.references.values_mut() {
                if let Some(replacement) = replacements.get(child_path) {
                    *child_path = replacement.clone();
                }
            }
            let (put, updated_known) = self
                .put_manifest_with_known_graph(&ancestor_manifest, known)
                .await?;
            known = updated_known;
            replacements.insert(old_ancestor.clone(), put.snow_path.clone());
            derived_objects.insert(old_ancestor, put.snow_path);
        }

        let now = self.current_time();
        let mut rewritten_trees: Vec<(String, FsTree)> = Vec::new();
        for (tree_id, (old_tree_key, old_tree)) in &target_trees {
            let has_replacement = old_tree
                .entries
                .values()
                .any(|snow_path| replacements.contains_key(snow_path));
            if !has_replacement {
                continue;
            }
            let mut entries = BTreeMap::new();
            for (virtual_path, snow_path) in &old_tree.entries {
                let mapped = replacements
                    .get(snow_path)
                    .cloned()
                    .unwrap_or_else(|| snow_path.clone());
                entries.insert(virtual_path.clone(), mapped);
            }
            let new_tree = FsTree {
                header: FsTreeHeader {
                    schema_version: old_tree.header.schema_version,
                    id: old_tree.header.id.clone(),
                    name: old_tree.header.name.clone(),
                    parent_id: Some(old_tree_key.as_str().to_string()),
                    timestamp: now,
                    compression: old_tree.header.compression,
                },
                entries,
            };
            rewritten_trees.push((tree_id.clone(), new_tree));
        }

        let generation = current.generation + 1;
        let mut next = current.clone();
        next.generation = generation;
        next.updated_at = now;
        if tree_ids.is_none() {
            // Rebuild the direct-pin map from scratch so overlapping mappings
            // (for example `A -> B` and `B -> B'`) keep every pinned target.
            let mut pinned_objects: BTreeMap<SnowPath, PinnedObject> = BTreeMap::new();
            for (old_pin, pinned_obj) in &current.pinned_objects {
                if let Some(replacement) = replacements.get(old_pin) {
                    pinned_objects
                        .entry(replacement.clone())
                        .or_insert(PinnedObject { pinned_at: now });
                } else {
                    pinned_objects
                        .entry(old_pin.clone())
                        .or_insert_with(|| pinned_obj.clone());
                }
            }
            next.pinned_objects = pinned_objects;
        }

        // Verify that the new object, every derived ancestor, every entry of
        // every rewritten FsTree (including unaffected sibling roots), and
        // every affected direct pin in `next.pinned_objects` have complete
        // transitive manifest and blob dependency closures before writing any
        // rewritten tree or advancing the active flake.
        let mut roots_to_verify: Vec<SnowPath> =
            Vec::with_capacity(1 + derived_objects.len() + rewritten_trees.len());
        roots_to_verify.push(new_path.clone());
        roots_to_verify.extend(derived_objects.values().cloned());
        for (_tree_id, tree) in &rewritten_trees {
            roots_to_verify.extend(tree.entries.values().cloned());
        }
        for old_pin in current.pinned_objects.keys() {
            if let Some(replacement) = replacements.get(old_pin) {
                if next.pinned_objects.contains_key(replacement) {
                    roots_to_verify.push(replacement.clone());
                }
            }
        }
        roots_to_verify.sort();
        roots_to_verify.dedup();
        self.verify_closure_dependencies(&roots_to_verify).await?;

        let mut updated_trees: BTreeMap<String, TreeKey> = BTreeMap::new();
        for (tree_id, new_tree) in rewritten_trees {
            let put_tree = self.put_tree_inner(&new_tree).await?;
            updated_trees.insert(tree_id, put_tree.tree_key);
        }
        for (tree_id, new_tree_key) in &updated_trees {
            let pinned = next
                .pinned_trees
                .get_mut(tree_id)
                .ok_or_else(|| StorageError::NotFound(format!("pinned tree {tree_id}")))?;
            pinned.generation = generation;
            pinned.tree_key = new_tree_key.clone();
            pinned.record_history_entry(
                PinnedTreeHistory {
                    generation,
                    tree_key: new_tree_key.clone(),
                    timestamp: now,
                },
                self.flake_config.history_retention,
            );
        }
        let flake = self.commit_flake(&current, etag, next).await?;
        Ok(CascadeUpdateResult {
            old_path: old_path.clone(),
            new_path,
            derived_objects,
            updated_trees,
            flake,
        })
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
        let (active, _etag) = self.load_active_flake_or_empty().await?;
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
        let (active, _history, flakes) = self.load_root_flakes_detailed().await?;
        if active.is_none() && self.archive_prefixes_have_objects().await? {
            return Err(StorageError::MissingActiveFlake(
                "active meta/snow.flake is missing while archive data or history exists"
                    .to_string(),
            ));
        }
        let (direct_objects, _trees) = self.root_direct_objects(&flakes).await?;
        if direct_objects.is_empty() {
            return Ok(BTreeSet::new());
        }
        let (objects, _blobs) = self.collect_reachable_manifests(&direct_objects).await?;
        Ok(objects)
    }
}
