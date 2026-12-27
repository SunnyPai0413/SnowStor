//! SnowStor: local immutable blob storage + SQLite catalog + materialized views.

pub mod cli;
pub mod config;
pub mod db;
pub mod export;
pub mod fs;
pub mod gc;
pub mod ignore;
pub mod ingest;
pub mod materialize;
pub mod model;

pub use config::*;
pub use db::{
    cosine_similarity, decode_embedding_f32_le, default_orphan_grace, encode_embedding_f32_le,
    normalize_embedding_f32, validate_embedding_vector, validate_sqlite_vec_extension_path, MetaDb,
};
pub use export::{export_tree, ExportReport};
pub use fs::*;
pub use gc::{run_blob_gc, run_gc_with_db, GcOptions, GcReport};
pub use ignore::{is_ignored_name, is_ignored_path};
#[cfg(any(test, feature = "test-util"))]
pub use ingest::ingest_source_with_before_unlink_hook;
pub use ingest::{
    ingest_all, ingest_all_with_stop, ingest_source, IngestReport, SourceIngestReport,
};
pub use materialize::{
    materialize, materialize_all, materialize_tree, MaterializeReport, VIEWS_DIR,
};
pub use model::*;
