//! SnowStor: local immutable blob storage + SQLite catalog + materialized views.

pub mod cli;
pub mod config;
pub mod db;
pub mod export;
pub mod fs;
pub mod gc;
pub mod ingest;
pub mod materialize;
pub mod model;
pub mod store;

#[cfg(test)]
use std::cell::RefCell;

#[cfg(test)]
thread_local! {
    static WARN_CAPTURE: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
}

/// Minimal dependency-free warning logger: writes `[WARN] {msg}` to stderr.
pub(crate) fn warn_log(msg: &str) {
    #[cfg(test)]
    {
        if WARN_CAPTURE.with(|cell| {
            if let Some(buf) = cell.borrow_mut().as_mut() {
                buf.push(msg.to_owned());
                return true;
            }
            false
        }) {
            return;
        }
    }
    eprintln!("[WARN] {msg}");
}

/// Capture `warn_log` calls made on this thread while `f` runs (unit tests only).
#[cfg(test)]
pub(crate) fn capture_warnings<F: FnOnce() -> R, R>(f: F) -> (R, Vec<String>) {
    struct ClearOnDrop;
    impl Drop for ClearOnDrop {
        fn drop(&mut self) {
            WARN_CAPTURE.with(|cell| {
                cell.borrow_mut().take();
            });
        }
    }
    WARN_CAPTURE.with(|cell| *cell.borrow_mut() = Some(Vec::new()));
    let guard = ClearOnDrop;
    let result = f();
    let warnings = WARN_CAPTURE.with(|cell| cell.borrow_mut().take().unwrap_or_default());
    drop(guard);
    (result, warnings)
}

// Minimal intentional public re-exports for main.rs and integration tests:
pub use config::{
    AiConfig, AppConfig, GcConfig, IngestConfig, PathsConfig, SourceConfig, SourceMode,
    DEFAULT_ORPHAN_GRACE_SECS, DEFAULT_STAGING_GRACE_SECS,
};
pub use db::{
    cosine_similarity, decode_embedding_f32_le, default_orphan_grace, encode_embedding_f32_le,
    normalize_embedding_f32, validate_embedding_vector, MetaDb, TreeItem, TreePlan,
};
pub use export::{export_tree, ExportReport};
pub use fs::{ensure_same_fs, BlobStore, IngestMethod, LocalIngestOptions, PutOutcome};
pub use gc::{apply_gc, plan_gc, run_blob_gc, run_gc_with_db, GcOptions, GcPlan, GcReport};
pub use ingest::{
    ingest_all, ingest_all_with_stop, ingest_source, is_ignored_path, IngestReport,
    SourceIngestReport,
};
pub use materialize::{
    materialize, materialize_all, materialize_tree, MaterializeReport, VIEWS_DIR,
};
pub use model::*;
pub use store::{OpenMode, Store, STORE_ID_FILE};
