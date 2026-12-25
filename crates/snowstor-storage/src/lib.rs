//! SnowStor v0.1 S3 storage layer, capability probing, Mark-and-Sweep GC, and integrity scrubber.

pub mod error;
pub mod gc;
pub mod memory;
pub mod object_store;
pub mod s3;
pub mod scrub;
pub mod store;

pub use error::{StorageError, StorageResult};
pub use gc::{run_gc, GcOptions, GcReport};
pub use memory::MemoryObjectStore;
pub use object_store::{
    validate_s3_object_key, BoxFuture, ByteStream, GetObjectResponse, GetObjectStreamResponse,
    HeadObjectResponse, ObjectStore, ObjectSummary, PutCondition, PutObjectRequest,
    PutObjectResponse, PutObjectStreamRequest, S3Capabilities,
};
pub use s3::{S3ConfigSource, S3ObjectStore};
pub use scrub::{run_scrub, scrub, CorruptedItem, ScrubReport};
pub use store::{
    BlobUploadResult, CascadeUpdateResult, Clock, ManifestPutResult, SnowStore, TreePutResult,
    BLOBS_PREFIX, DEFAULT_STAGE_CHUNK_BYTES, EMPTY_SHA256_HEX, FLAKE_HISTORY_PREFIX, META_PREFIX,
    OBJECTS_PREFIX, TREES_PREFIX, UPLOADS_PREFIX,
};
