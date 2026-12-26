//! SnowStor single authoritative NVMe SQLite sidecar.
//!
//! The database stores all metadata, entity versions and relations, read-only
//! trees, ingestion clues, mirror state, AI semantics (with an FTS5 index and
//! automatic triggers), and embeddings (with an optional `sqlite-vec`
//! extension and deterministic cosine fallback).
//!
//! Connections enable WAL (for file databases), `synchronous=FULL`,
//! `foreign_keys=ON`, and a 5 second busy timeout. Schema migrations are
//! idempotent and tracked in `schema_migrations` starting at version 1.

pub mod db;
pub mod embeddings;
pub mod error;
pub mod model;
mod schema;
mod time;

pub use db::{
    default_orphan_grace, validate_sqlite_vec_extension_path, SidecarDb, DEFAULT_ORPHAN_GRACE_SECS,
};
pub use embeddings::{
    cosine_similarity, decode_embedding_f32_le, embed_text, encode_embedding_f32_le,
    validate_embedding_vector, DETERMINISTIC_EMBEDDING_DIM, DETERMINISTIC_EMBEDDING_MODEL,
};
pub use error::{SidecarError, SidecarResult};
pub use model::*;
