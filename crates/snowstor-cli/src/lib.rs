//! Reusable library modules for the SnowStor `snow` CLI and integration tests.
//!
//! * [`client`] — multi-protocol HTTP/1.1, h2c, HTTP/2 TLS, and HTTP/3 client.
//! * [`fs_ops`] — safe local filesystem import/export with POSIX metadata.
//! * [`cli`] — clap command definitions and execution logic.

pub mod cli;
pub mod client;
pub mod fs_ops;

pub use client::{ClientConfig, ClientError, ClientResult, ProtocolMode, ResponseMeta, SnowClient};
pub use fs_ops::{
    derive_path, export_manifest, export_object, export_tree, import_path, DeriveOptions,
    DeriveResult, ExportReport, FsError, FsResult, ImportOptions, ImportResult, TreeExportReport,
};
