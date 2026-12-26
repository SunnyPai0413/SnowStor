//! Thread-safe in-memory [`BlobStore`] for unit tests.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::{stream, StreamExt};
use sha2::{Digest, Sha256};
use snowstor_core::{BlobHash, HashAlgorithm};

use crate::error::{StorageError, StorageResult};
use crate::{BlobStore, BoxFuture, ByteStream};

/// A thread-safe, purely in-memory content-addressed blob store.
///
/// Cloning shares the same underlying map (backed by an `Arc<Mutex<_>>`), so
/// all clones observe the same blobs. `put` performs real streaming SHA-256
/// verification and rejects `blake3` hashes with
/// [`StorageError::UnsupportedAlgorithm`].
#[derive(Clone, Debug, Default)]
pub struct MemBlobStore {
    inner: Arc<Mutex<BTreeMap<BlobHash, Bytes>>>,
}

impl MemBlobStore {
    /// Create an empty in-memory blob store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the number of stored blobs.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Return whether the store currently holds no blobs.
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    /// Return whether `hash` is currently stored.
    pub fn contains(&self, hash: &BlobHash) -> bool {
        self.lock().contains_key(hash)
    }

    /// Return the raw stored bytes for `hash`, if present.
    pub fn raw_bytes(&self, hash: &BlobHash) -> Option<Bytes> {
        self.lock().get(hash).cloned()
    }

    /// Return all stored blob hashes in deterministic order.
    pub fn keys(&self) -> Vec<BlobHash> {
        self.lock().keys().cloned().collect()
    }

    /// Remove all stored blobs.
    pub fn clear(&self) {
        self.lock().clear();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, BTreeMap<BlobHash, Bytes>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl BlobStore for MemBlobStore {
    fn put<'a>(
        &'a self,
        hash: &'a BlobHash,
        stream: ByteStream,
    ) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            if hash.algorithm() != HashAlgorithm::Sha256 {
                return Err(StorageError::UnsupportedAlgorithm);
            }

            let mut hasher = Sha256::new();
            let mut buffer = Vec::new();
            let mut stream = stream;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                hasher.update(&chunk);
                buffer.extend_from_slice(&chunk);
            }

            let actual_hex = hex::encode(hasher.finalize());
            if actual_hex != hash.hex() {
                return Err(StorageError::IntegrityMismatch {
                    expected: hash.to_string(),
                    actual: format!("sha256-{actual_hex}"),
                });
            }

            self.lock().insert(hash.clone(), Bytes::from(buffer));
            Ok(())
        })
    }

    fn get<'a>(&'a self, hash: &'a BlobHash) -> BoxFuture<'a, StorageResult<ByteStream>> {
        Box::pin(async move {
            let bytes = self
                .lock()
                .get(hash)
                .cloned()
                .ok_or_else(|| StorageError::NotFound(hash.to_string()))?;
            let byte_stream: ByteStream = Box::pin(stream::once(async move { Ok(bytes) }));
            Ok(byte_stream)
        })
    }

    fn exists<'a>(&'a self, hash: &'a BlobHash) -> BoxFuture<'a, StorageResult<bool>> {
        Box::pin(async move { Ok(self.contains(hash)) })
    }

    fn delete<'a>(&'a self, hash: &'a BlobHash) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            self.lock().remove(hash);
            Ok(())
        })
    }
}
