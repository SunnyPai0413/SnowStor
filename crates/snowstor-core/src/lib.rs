//! SnowStor v0.1 core domain models, canonical serialization, configuration, and vector store traits.
//!
//! The crate is organized into focused modules that implement the frozen
//! `docs/SPEC-v0.1.md` contract:
//!
//! * [`error`] — shared [`CoreError`] / [`CoreResult`] types.
//! * [`path`] — content-addressed keys ([`BlobKey`], [`SnowPath`], [`TreeKey`],
//!   [`FlakeHistoryKey`], [`Sha256Hex`]) and POSIX path validators.
//! * [`canonical`] — deterministic canonical JSON and SHA-256 helpers.
//! * [`manifest`] — the immutable [`Manifest`] model and validation.
//! * [`tree`] — flat sorted JSONL [`FsTree`] snapshots and diffs.
//! * [`flake`] — the mutable [`SnowFlake`] root, pins, and history retention.
//! * [`dag`] — pure cycle detection, transitive closure, and referrers.
//! * [`config`] — defaults, TOML, and `SNOWSTOR_*` environment configuration.
//! * [`vector`] — reserved Phase 2+ vector store trait and no-op implementation.

pub mod canonical;
pub mod config;
pub mod dag;
pub mod error;
pub mod flake;
pub mod manifest;
pub mod path;
pub mod tree;
pub mod vector;

pub use canonical::{
    sha256_base64, sha256_bytes, to_canonical_json_bytes, to_canonical_json_string,
};
pub use config::{
    validate_endpoint, AppConfig, CliConfigOverrides, ConditionalWriteMode, FlakeConfig, GcConfig,
    S3Config, ServerConfig, SidecarConfig, VectorBucketConfig,
};
pub use dag::{
    check_acyclic, compute_ancestor_cascade_order, compute_closure, compute_referrers,
    ClosureResult, MAX_DAG_DEPTH, MAX_DAG_NODES,
};
pub use error::{CoreError, CoreResult};
pub use flake::{
    FlakeHistoryEntry, PinnedObject, PinnedTree, PinnedTreeHistory, SnowFlake, ACTIVE_FLAKE_KEY,
};
pub use manifest::{ContentEntry, Manifest, NodeMetadata, SCHEMA_VERSION};
pub use path::{
    validate_relative_path, validate_virtual_path, BlobKey, FlakeHistoryKey, Sha256Hex, SnowPath,
    TreeKey,
};
pub use tree::{
    FsTree, FsTreeHeader, TreeCompression, TreeDiff, TreeDiffEntry, MAX_TREE_DECOMPRESSED_BYTES,
    ZSTD_COMPRESSION_LEVEL,
};
pub use vector::{
    NoopVectorStore, VectorHit, VectorQuery, VectorRecord, VectorStore, VectorStoreError,
};
