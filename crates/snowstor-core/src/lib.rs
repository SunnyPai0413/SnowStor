//! SnowStor core domain models for the local Blob + SQLite + read-only WebDAV
//! architecture.
//!
//! The crate is organized into focused modules:
//!
//! * [`error`] — shared [`CoreError`] / [`CoreResult`] types.
//! * [`blob_hash`] — [`BlobHash`] parsing, algorithm metadata, and sharded
//!   on-disk layout.
//! * [`path`] — relative virtual path validation and [`TreeName`] validation.
//! * [`model`] — [`EntityKind`] and POSIX [`EntityMeta`] validation.
//! * [`ignore`] — hard-coded Syncthing / OS junk file ignore rules.
//! * [`config`] — defaults, TOML/env/CLI configuration, and local ingestion
//!   source configuration.
//! * [`id`] — ULID generation/validation and UUID v4 identifiers.

pub mod blob_hash;
pub mod config;
pub mod error;
pub mod id;
pub mod ignore;
pub mod model;
pub mod path;

pub use blob_hash::{BlobHash, HashAlgorithm, HASH_HEX_LEN};
pub use config::{
    AiConfig, AppConfig, CliConfigOverrides, GcConfig, IngestConfig, PathsConfig, ServerConfig,
    SourceConfig, SourceMode, DEFAULT_BATCH_MAX_BYTES, DEFAULT_BATCH_MAX_FILES,
    DEFAULT_COOLDOWN_SECS, DEFAULT_DATA_ROOT, DEFAULT_HTTP_BIND, DEFAULT_ORPHAN_GRACE_SECS,
    DEFAULT_POLL_INTERVAL_SECS, DEFAULT_SOURCE_HOST, DEFAULT_SQLITE_FILE,
    DEFAULT_STAGING_GRACE_SECS, MAX_SOURCE_ID_LEN,
};
pub use error::{CoreError, CoreResult};
pub use id::{
    generate_ulid, generate_uuid_v4, is_valid_ulid, new_entity_id, ulid_timestamp_millis,
    validate_ulid, ULID_LEN,
};
pub use ignore::{is_ignored_name, is_ignored_path};
pub use model::{EntityKind, EntityMeta, MAX_UNIX_MODE};
pub use path::{
    validate_tree_name, validate_virtual_path, TreeName, MAX_TREE_NAME_LEN,
};
