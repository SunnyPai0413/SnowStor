//! SnowStor local content-addressed blob storage.
//!
//! The crate exposes the minimal asynchronous [`BlobStore`] trait (four
//! streaming primitives: `put`, `get`, `exists`, and `delete`), a local
//! filesystem implementation ([`LocalFsBlobStore`]) with reflink/hardlink
//! ingestion and export helpers, an in-memory implementation
//! ([`MemBlobStore`]) for tests, and the pure-filesystem Mark-and-Sweep GC
//! helper ([`run_blob_gc`]).
//!
//! There is intentionally no S3 implementation, no network protocol, and no
//! SQLite dependency in this crate. Active blob sets for GC are supplied by
//! the caller (the sidecar database).

pub mod error;
pub mod gc;
pub mod local;
pub mod memory;

use std::future::Future;
use std::pin::Pin;

use bytes::Bytes;
use futures::Stream;
use snowstor_core::BlobHash;

pub use error::{StorageError, StorageResult};
pub use gc::{run_blob_gc, run_blob_gc_at, GcOptions, GcReport};
pub use local::{
    IngestMethod, LocalFsBlobStore, LocalIngestOptions, BLOBS_DIR, STAGING_DIR,
};
pub use memory::MemBlobStore;

/// A boxed future returned by the asynchronous [`BlobStore`] primitives.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// A streaming sequence of blob bytes.
///
/// Stream items are [`StorageResult<Bytes>`] chunks; a chunk error terminates
/// the operation with an error rather than silently truncating data.
pub type ByteStream = Pin<Box<dyn Stream<Item = StorageResult<Bytes>> + Send + 'static>>;

/// The four-primitive asynchronous content-addressed blob store contract.
///
/// Implementations are content-addressed: callers supply the expected
/// [`BlobHash`] alongside the byte stream for `put`, and implementations must
/// verify the bytes against that hash before publishing the blob.
pub trait BlobStore {
    /// Stream `stream` into the store under `hash`, verifying the digest.
    fn put<'a>(
        &'a self,
        hash: &'a BlobHash,
        stream: ByteStream,
    ) -> BoxFuture<'a, StorageResult<()>>;

    /// Open a streaming reader for the blob identified by `hash`.
    ///
    /// Returns [`StorageError::NotFound`] when the blob does not exist.
    fn get<'a>(&'a self, hash: &'a BlobHash) -> BoxFuture<'a, StorageResult<ByteStream>>;

    /// Return whether a blob with `hash` currently exists.
    fn exists<'a>(&'a self, hash: &'a BlobHash) -> BoxFuture<'a, StorageResult<bool>>;

    /// Delete the blob with `hash`, succeeding idempotently if it is absent.
    fn delete<'a>(&'a self, hash: &'a BlobHash) -> BoxFuture<'a, StorageResult<()>>;
}
