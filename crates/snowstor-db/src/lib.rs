//! SnowStor single authoritative NVMe SQLite database.
//!
//! The database stores all metadata, entity versions and relations, read-only
//! trees, ingestion clues, mirror state, AI semantics (with an FTS5 index and
//! automatic triggers), and externally supplied embeddings (with an optional
//! `sqlite-vec` extension and exact cosine fallback).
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
    default_orphan_grace, validate_sqlite_vec_extension_path, MetaDb, DEFAULT_ORPHAN_GRACE_SECS,
};
pub use embeddings::{
    cosine_similarity, decode_embedding_f32_le, encode_embedding_f32_le, normalize_embedding_f32,
    validate_embedding_vector, VEC0_DIMENSION,
};
pub use error::{DbError, DbResult};
pub use model::*;
