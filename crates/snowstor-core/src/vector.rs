//! Reserved Phase 2+ vector store abstraction.
//!
//! The trait and data types in this module are intentionally decoupled from
//! core objects, digests, and garbage collection. They exist only as a stable
//! integration point for a future SeaweedFS S3 Vector Buckets backend.

use std::collections::BTreeMap;

use thiserror::Error;

/// An embedding record to upsert into a vector store.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorRecord {
    /// Stable record identifier (for example, a snow path string).
    pub id: String,
    /// Embedding vector values.
    pub embedding: Vec<f32>,
    /// Optional filterable metadata.
    pub metadata: BTreeMap<String, String>,
}

/// A similarity query against a vector store.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorQuery {
    /// Query embedding vector.
    pub embedding: Vec<f32>,
    /// Maximum number of hits to return.
    pub top_k: usize,
    /// Optional metadata equality filters.
    pub filter: BTreeMap<String, String>,
}

/// A single similarity hit returned by a vector store.
#[derive(Debug, Clone, PartialEq)]
pub struct VectorHit {
    /// Identifier of the matched record.
    pub id: String,
    /// Similarity score.
    pub score: f32,
    /// Metadata associated with the matched record.
    pub metadata: BTreeMap<String, String>,
}

/// Errors produced by a [`VectorStore`] backend.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum VectorStoreError {
    /// The requested operation is not supported by this backend.
    #[error("vector store operation is not supported")]
    Unsupported,
    /// An opaque backend failure occurred.
    #[error("vector store backend error: {0}")]
    Backend(String),
}

/// Reserved async interface for Phase 2+ vector retrieval.
#[allow(async_fn_in_trait)]
pub trait VectorStore {
    /// Insert or update an embedding record.
    async fn upsert_embedding(&self, record: VectorRecord) -> Result<(), VectorStoreError>;

    /// Query the most similar records to `query`.
    async fn query_similar(&self, query: VectorQuery) -> Result<Vec<VectorHit>, VectorStoreError>;

    /// Delete the embedding record with `id`.
    async fn delete_embedding(&self, id: &str) -> Result<(), VectorStoreError>;
}

/// A no-op [`VectorStore`] implementation used by default in v0.1.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NoopVectorStore;

impl VectorStore for NoopVectorStore {
    async fn upsert_embedding(&self, _record: VectorRecord) -> Result<(), VectorStoreError> {
        Ok(())
    }

    async fn query_similar(&self, _query: VectorQuery) -> Result<Vec<VectorHit>, VectorStoreError> {
        Ok(Vec::new())
    }

    async fn delete_embedding(&self, _id: &str) -> Result<(), VectorStoreError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn noop_vector_store_accepts_all_operations() {
        // Minimal blocking poll helper so tests need no async runtime dependency.
        fn block_on<F: std::future::Future>(future: F) -> F::Output {
            use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

            fn clone(_: *const ()) -> RawWaker {
                RawWaker::new(std::ptr::null(), &VTABLE)
            }
            fn noop(_: *const ()) {}
            static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, noop, noop, noop);

            let waker = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) };
            let mut context = Context::from_waker(&waker);
            let mut future = Box::pin(future);
            loop {
                match future.as_mut().poll(&mut context) {
                    Poll::Ready(value) => return value,
                    Poll::Pending => std::thread::yield_now(),
                }
            }
        }

        let store = NoopVectorStore;
        let record = VectorRecord {
            id: "sha256-demo".to_string(),
            embedding: vec![0.1, 0.2],
            metadata: BTreeMap::new(),
        };
        assert_eq!(block_on(store.upsert_embedding(record)), Ok(()));

        let query = VectorQuery {
            embedding: vec![0.1, 0.2],
            top_k: 5,
            filter: BTreeMap::new(),
        };
        assert_eq!(block_on(store.query_similar(query)), Ok(Vec::new()));
        assert_eq!(block_on(store.delete_embedding("sha256-demo")), Ok(()));
    }
}
