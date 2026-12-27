//! Reusable library modules for the SnowStor `snow` CLI and integration tests.
//!
//! * [`cli`] — clap command definitions and command execution.
//! * [`fs_ops`] — read-only local export helpers (reflink-first file export,
//!   symlink restoration, and empty-directory restoration).
//! * [`ingest`] — local directory ingester for dropzone and mirror sources.
//! * [`materialize`] — incremental hardlink projection into `views/`.

pub mod cli;
pub mod fs_ops;
pub mod ingest;
pub mod materialize;
mod safe_fs;

pub use fs_ops::{export_tree, ExportReport};
pub use ingest::{
    ingest_all, ingest_all_with_stop, ingest_source, IngestReport, SourceIngestReport,
};
pub use materialize::{
    materialize, materialize_all, materialize_tree, MaterializeReport, VIEWS_DIR,
};
