//! Request and response data transfer objects for the SnowStor REST API.
//!
//! All request/response DTOs are re-exported here so clients (such as the
//! `snow` CLI) can share the exact wire types without duplicating schema
//! definitions.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use snowstor_core::SCHEMA_VERSION;

pub use snowstor_core::{
    ClosureResult, FlakeHistoryEntry, FsTree, FsTreeHeader, Manifest, SnowFlake, SnowPath,
    TreeCompression, TreeDiff, TreeKey,
};
pub use snowstor_sidecar::{
    CachedTreeLocation, CommittedObjectRecord, PassiveCueInput, PassiveCueRecord,
    SemanticStateRecord, SemanticStatus,
};
pub use snowstor_storage::{
    BlobUploadResult, CascadeUpdateResult, CorruptedItem, GcReport, ManifestPutResult,
    S3Capabilities, ScrubReport, TreePutResult,
};

/// Response body for `GET /v1/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    /// Server status string (`"ok"` when healthy).
    pub status: String,
    /// Server crate version.
    pub version: String,
    /// Supported protocol identifiers.
    pub protocols: Vec<String>,
    /// Plaintext HTTP/1.1 + h2c listener address.
    pub http_addr: SocketAddr,
    /// TLS HTTPS listener address, when enabled.
    pub tls_addr: Option<SocketAddr>,
    /// UDP HTTP/3 port, when enabled.
    pub h3_port: Option<u16>,
    /// S3 capability probe results.
    pub capabilities: S3Capabilities,
}

/// Request body for `POST /v1/trees`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreateTreeRequest {
    /// Explicit immutable tree identifier.
    pub tree_id: String,
    /// Human-readable tree name.
    pub name: String,
    /// Optional parent tree identifier.
    #[serde(default)]
    pub parent_id: Option<String>,
    /// Persisted compression mode.
    #[serde(default)]
    pub compression: TreeCompression,
    /// Optional snapshot timestamp; defaults to the current UTC time.
    #[serde(default)]
    pub timestamp: Option<DateTime<Utc>>,
    /// Virtual path -> snow path mapping.
    pub entries: BTreeMap<String, SnowPath>,
}

impl CreateTreeRequest {
    /// Convert this request into an [`FsTree`] ready to persist.
    pub fn into_tree(self) -> FsTree {
        FsTree {
            header: FsTreeHeader {
                schema_version: SCHEMA_VERSION,
                id: self.tree_id,
                name: self.name,
                parent_id: self.parent_id,
                timestamp: self.timestamp.unwrap_or_else(Utc::now),
                compression: self.compression,
            },
            entries: self.entries,
        }
    }
}

/// Query parameters for `GET /v1/trees/diff`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeDiffQuery {
    /// Source tree key.
    pub from: TreeKey,
    /// Target tree key.
    pub to: TreeKey,
}

/// Query parameters for `GET /v1/trees`.
///
/// Accepts `?tree_key=...` per the v0.1 specification, with `?key=...` kept as
/// a backwards-compatible alias.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeKeyQuery {
    /// Tree key to fetch (`tree_key` query parameter).
    #[serde(default)]
    pub tree_key: Option<TreeKey>,
    /// Backwards-compatible alias for `tree_key`.
    #[serde(default)]
    pub key: Option<TreeKey>,
}

impl TreeKeyQuery {
    /// Resolve the requested tree key, preferring `tree_key` over `key`.
    pub fn into_tree_key(self) -> Option<TreeKey> {
        self.tree_key.or(self.key)
    }
}

/// Response body for `GET /v1/objects/{snow_path}/referrers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferrersResponse {
    /// Target snow path.
    pub snow_path: SnowPath,
    /// Direct referrers of the target across active Flake roots.
    pub referrers: Vec<SnowPath>,
}

/// Response body for `GET /v1/flake`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlakeResponse {
    /// Current active snow flake.
    pub flake: SnowFlake,
    /// ETag of the active flake object, when present.
    pub etag: Option<String>,
}

/// Response body for `GET /v1/flake/history`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlakeHistoryResponse {
    /// Retained historical flake entries.
    pub history: Vec<FlakeHistoryEntry>,
}

/// Request body for `POST /v1/flake/trees/{tree_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinTreeRequest {
    /// Expected current flake generation.
    pub expected_generation: u64,
    /// Tree key to pin or advance.
    pub tree_key: TreeKey,
}

/// Request body (or query parameter) carrying an expected flake generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpectedGenerationRequest {
    /// Expected current flake generation.
    pub expected_generation: u64,
}

/// Request body for `POST /v1/flake/pins`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinObjectRequest {
    /// Expected current flake generation.
    pub expected_generation: u64,
    /// Snow path to directly pin.
    pub snow_path: SnowPath,
}

/// Request body for `POST /v1/flake/rollback`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollbackRequest {
    /// Expected current flake generation.
    pub expected_generation: u64,
    /// Retained historical generation to restore.
    pub target_generation: u64,
}

/// Request body for `POST /v1/objects/{snow_path}/derive`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeriveObjectRequest {
    /// Replacement manifest for the old snow object.
    pub manifest: Manifest,
    /// Expected current flake generation.
    pub expected_generation: u64,
    /// Optional subset of pinned tree identifiers to update.
    #[serde(default)]
    pub tree_ids: Option<Vec<String>>,
}

/// Request body for `POST /v1/sidecar/trees/cache`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheTreesRequest {
    /// Optional specific tree key to cache; `None` caches all active pinned trees.
    #[serde(default)]
    pub tree_key: Option<TreeKey>,
}

/// Response body for `POST /v1/sidecar/trees/cache`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheTreesResponse {
    /// Active pinned tree keys that are now cached locally.
    pub cached_tree_keys: Vec<TreeKey>,
}

/// Request body for `POST /v1/gc`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcRequest {
    /// Report without deleting when true.
    #[serde(default)]
    pub dry_run: bool,
    /// Optional grace-period override in seconds.
    #[serde(default)]
    pub grace_period_secs: Option<u64>,
    /// Allow destructive GC when `meta/snow.flake` is missing.
    #[serde(default)]
    pub allow_empty_root: bool,
}

/// Response body for `POST /v1/sidecar/cues`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CueIdResponse {
    /// SQLite `AUTOINCREMENT` row identifier.
    pub id: i64,
}

/// Response body for `GET /v1/sidecar/todo`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TodoResponse {
    /// Snow paths still awaiting semantic processing.
    pub todo: Vec<SnowPath>,
}

/// Generic acknowledgement response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AckResponse {
    /// Whether the operation succeeded.
    pub ok: bool,
}
