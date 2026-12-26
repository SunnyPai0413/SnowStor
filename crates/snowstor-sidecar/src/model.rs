//! Domain data transfer objects for the single authoritative SQLite sidecar.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use snowstor_core::{BlobHash, EntityKind, EntityMeta};

use crate::error::SidecarError;

/// Default limit for FTS5 and vector searches.
pub const DEFAULT_SEARCH_LIMIT: usize = 50;
/// Maximum allowed search limit.
pub const MAX_SEARCH_LIMIT: usize = 200;
/// The only allowed tree mode (`trees.mode CHECK(mode IN ('ro'))`).
pub const TREE_MODE_RO: &str = "ro";

/// Clamp a requested search limit into `1..=200`, defaulting to `50`.
pub fn clamp_search_limit(limit: Option<usize>) -> usize {
    limit
        .unwrap_or(DEFAULT_SEARCH_LIMIT)
        .clamp(1, MAX_SEARCH_LIMIT)
}

/// Vector backend actually active on a sidecar database handle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum VecBackend {
    /// The optional `sqlite-vec` loadable extension was loaded and its `vec0`
    /// virtual table is available.
    SqliteVec,
    /// Deterministic local fallback using exact cosine similarity over
    /// `ai_semantics_embeddings.embedding_f32`.
    DeterministicCosine,
}

impl VecBackend {
    /// Stable identifier reported by health endpoints and search responses.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SqliteVec => "sqlite-vec",
            Self::DeterministicCosine => "deterministic-cosine",
        }
    }
}

impl fmt::Display for VecBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Status of an entity's AI semantic record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AiSemanticStatus {
    /// Awaiting semantic processing.
    Pending,
    /// Semantic processing finished.
    Done,
    /// Semantic processing explicitly skipped.
    Ignored,
}

impl AiSemanticStatus {
    /// Return the lowercase value stored in `ai_semantics.status`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Done => "done",
            Self::Ignored => "ignored",
        }
    }

    /// Return all valid statuses in a stable order.
    pub const fn all() -> [Self; 3] {
        [Self::Pending, Self::Done, Self::Ignored]
    }
}

impl fmt::Display for AiSemanticStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for AiSemanticStatus {
    type Err = SidecarError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "done" => Ok(Self::Done),
            "ignored" => Ok(Self::Ignored),
            other => Err(SidecarError::InvalidData(format!(
                "unknown AI semantic status {other:?}"
            ))),
        }
    }
}

/// Actual SQLite pragma values observed on a live sidecar connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlitePragmaStatus {
    /// Current `PRAGMA journal_mode` value (`"wal"` for file databases).
    pub journal_mode: String,
    /// Current `PRAGMA synchronous` integer value (`2` means `FULL`).
    pub synchronous: i64,
    /// Whether `PRAGMA foreign_keys` is enabled.
    pub foreign_keys: bool,
    /// Current `PRAGMA busy_timeout` in milliseconds.
    pub busy_timeout: i64,
}

/// One applied schema migration row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaMigrationRecord {
    /// Applied schema version.
    pub version: u32,
    /// Time at which the version was applied.
    pub applied_at: DateTime<Utc>,
}

/// A content-addressed blob row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRecord {
    /// Validated `<algorithm>-<64 hex>` hash.
    pub hash: BlobHash,
    /// Logical size in bytes.
    pub size: u64,
    /// When the blob row was first registered.
    pub created_at: DateTime<Utc>,
    /// When the blob row was last verified.
    pub verified_at: DateTime<Utc>,
}

/// An entity row with validated metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityRecord {
    /// Entity identifier (UUID v4 by default).
    pub id: String,
    /// Entity kind.
    pub kind: EntityKind,
    /// Blob hash for file entities; `None` for symlinks/groups.
    pub blob_hash: Option<BlobHash>,
    /// Validated, normalized POSIX metadata.
    pub meta: EntityMeta,
    /// Canonical JSON stored in `entities.meta_json`.
    pub meta_json: String,
    /// When the entity was created.
    pub created_at: DateTime<Utc>,
    /// When the entity was last updated.
    pub updated_at: DateTime<Utc>,
}

/// Input for creating a new entity.
///
/// `meta_json` is validated with
/// [`EntityMeta::from_json_validated`](snowstor_core::EntityMeta::from_json_validated)
/// before it is persisted, so forbidden fields such as `xattr`, `acl`, and
/// `hardlink` are always rejected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEntityInput {
    /// Optional caller-supplied entity id; a UUID v4 is generated when absent.
    pub id: Option<String>,
    /// Entity kind.
    pub kind: EntityKind,
    /// Blob hash; required for files, forbidden for symlinks/groups.
    pub blob_hash: Option<BlobHash>,
    /// JSON metadata validated against `kind`.
    pub meta_json: String,
}

impl NewEntityInput {
    /// Create an input with an auto-generated entity id.
    pub fn new(kind: EntityKind, meta_json: impl Into<String>) -> Self {
        Self {
            id: None,
            kind,
            blob_hash: None,
            meta_json: meta_json.into(),
        }
    }

    /// Set an explicit entity id.
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Set the associated blob hash.
    pub fn with_blob_hash(mut self, hash: BlobHash) -> Self {
        self.blob_hash = Some(hash);
        self
    }

    /// Build an input from an already-typed [`EntityMeta`].
    pub fn from_meta(
        kind: EntityKind,
        meta: &EntityMeta,
        blob_hash: Option<BlobHash>,
    ) -> Result<Self, SidecarError> {
        let meta_json = meta.to_json()?;
        Ok(Self {
            id: None,
            kind,
            blob_hash,
            meta_json,
        })
    }
}

/// One persisted entity version row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityVersionRecord {
    /// Entity the version belongs to.
    pub entity_id: String,
    /// Monotonically increasing per-entity version number (starting at 1).
    pub version: i64,
    /// Blob hash introduced by this version.
    pub blob_hash: BlobHash,
    /// When this version was created.
    pub created_at: DateTime<Utc>,
}

/// One persisted entity relation row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityRelationRecord {
    /// Parent entity id.
    pub parent_id: String,
    /// Child entity id.
    pub child_id: String,
    /// Relation label.
    pub rel_name: String,
}

/// One read-only tree row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeRecord {
    /// Tree identifier.
    pub id: String,
    /// Validated unique tree name.
    pub name: String,
    /// Tree mode; always `"ro"`.
    pub mode: String,
    /// When the tree was created.
    pub created_at: DateTime<Utc>,
}

/// One tree entry row. `entity_id = None` expresses an empty directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeEntryRecord {
    /// Owning tree identifier.
    pub tree_id: String,
    /// Normalized POSIX virtual path.
    pub virtual_path: String,
    /// Referenced entity id, or `None` for an empty directory.
    pub entity_id: Option<String>,
    /// When the entry was last updated.
    pub updated_at: DateTime<Utc>,
}

/// Input for recording an ingestion clue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestClueInput {
    /// Source host label.
    pub source_host: String,
    /// Original path of the file on the source host.
    pub orig_path: String,
    /// Source file modification time.
    pub mtime: DateTime<Utc>,
}

/// One persisted ingestion clue row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestClueRecord {
    /// ULID identifying this clue.
    pub id: String,
    /// Entity that was ingested.
    pub entity_id: String,
    /// Source host label.
    pub source_host: String,
    /// Original path of the file on the source host.
    pub orig_path: String,
    /// Source file modification time.
    pub mtime: DateTime<Utc>,
    /// When the ingestion was committed.
    pub ingested_at: DateTime<Utc>,
}

/// Input for updating `mirror_state`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorStateInput {
    /// Source identifier from configuration.
    pub source_id: String,
    /// Source-relative path.
    pub rel_path: String,
    /// Source file size in bytes.
    pub size: u64,
    /// Source file modification time.
    pub mtime: DateTime<Utc>,
    /// Blob hash of the ingested content.
    pub blob_hash: BlobHash,
}

/// One persisted `mirror_state` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorStateRecord {
    /// Source identifier from configuration.
    pub source_id: String,
    /// Source-relative path.
    pub rel_path: String,
    /// Source file size in bytes.
    pub size: u64,
    /// Source file modification time.
    pub mtime: DateTime<Utc>,
    /// Blob hash of the ingested content.
    pub blob_hash: BlobHash,
    /// When the mirror state row was last updated.
    pub updated_at: DateTime<Utc>,
}

/// One item in a batch ingestion transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestBatchItem {
    /// Target read-only tree name; must already exist.
    pub tree_name: String,
    /// Normalized virtual path inside the target tree.
    pub virtual_path: String,
    /// Entity kind to create or update.
    pub kind: EntityKind,
    /// Blob hash for file items; `None` for symlinks/groups.
    pub blob_hash: Option<BlobHash>,
    /// Blob size in bytes for file items.
    pub blob_size: Option<u64>,
    /// JSON metadata validated against `kind`.
    pub meta_json: String,
    /// Optional mirror source id; when present `mirror_state` is updated for
    /// file items.
    pub source_id: Option<String>,
    /// Optional source-relative path; defaults to `virtual_path`.
    pub rel_path: Option<String>,
    /// Optional ingestion clue recorded in the same transaction.
    pub clue: Option<IngestClueInput>,
}

/// Per-item outcome of a committed batch ingestion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestItemOutcome {
    /// Virtual path processed.
    pub virtual_path: String,
    /// Entity id created or reused at the virtual path.
    pub entity_id: String,
    /// Whether a new entity row was created.
    pub entity_created: bool,
    /// Appended version number for file items.
    pub version: Option<i64>,
    /// Whether the blob row was created by this item.
    pub blob_created: bool,
    /// Recorded ingestion clue id, when supplied.
    pub clue_id: Option<String>,
    /// Whether a `mirror_state` row was updated.
    pub mirror_updated: bool,
}

/// Aggregate result of one committed batch ingestion transaction.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestBatchResult {
    /// Per-item outcomes in input order.
    pub items: Vec<IngestItemOutcome>,
    /// Number of new `blobs` rows inserted.
    pub blobs_created: usize,
    /// Number of existing `blobs` rows reused.
    pub blobs_existing: usize,
    /// Number of new `entities` rows created.
    pub entities_created: usize,
    /// Number of existing `entities` rows updated.
    pub entities_updated: usize,
    /// Number of `entity_versions` rows appended.
    pub versions_appended: usize,
    /// Number of `ingest_clues` rows recorded.
    pub clues_recorded: usize,
    /// Number of `mirror_state` rows updated.
    pub mirror_states_updated: usize,
}

/// Report returned by orphan entity GC.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrphanGcReport {
    /// Total orphan entities currently present.
    pub total_orphans: usize,
    /// Orphans older than the supplied grace period.
    pub eligible_orphans: usize,
    /// Orphans actually deleted (always 0 unless `prune_orphans` is true).
    pub pruned_entities: usize,
}

/// Input for upserting an entity's AI semantic row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AiSemanticInput {
    /// Entity the semantic record belongs to.
    pub entity_id: String,
    /// Semantic description.
    pub description: Option<String>,
    /// JSON-encoded tag array.
    pub tags_json: Option<String>,
    /// Processing status.
    pub status: AiSemanticStatus,
    /// Model that produced the semantic record.
    pub model: Option<String>,
}

/// One persisted `ai_semantics` row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AiSemanticRecord {
    /// Entity the semantic record belongs to.
    pub entity_id: String,
    /// Semantic description.
    pub description: Option<String>,
    /// JSON-encoded tag array.
    pub tags_json: Option<String>,
    /// Processing status.
    pub status: AiSemanticStatus,
    /// Model that produced the semantic record.
    pub model: Option<String>,
    /// When the semantic record was last updated.
    pub updated_at: DateTime<Utc>,
}

/// One FTS5 semantic search hit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticSearchHit {
    /// Matching entity id.
    pub entity_id: String,
    /// Semantic description.
    pub description: Option<String>,
    /// JSON-encoded tag array.
    pub tags_json: Option<String>,
    /// Semantic status.
    pub status: AiSemanticStatus,
    /// Model that produced the semantic record.
    pub model: Option<String>,
    /// When the semantic record was last updated.
    pub updated_at: DateTime<Utc>,
}

/// Result of an FTS5 semantic search, including the effective clamped limit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticSearchResult {
    /// Effective limit after defaulting/clamping.
    pub limit: usize,
    /// Matching semantic records ordered by FTS5 rank.
    pub results: Vec<SemanticSearchHit>,
}

/// One persisted embedding row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AiSemanticEmbeddingRecord {
    /// Entity the embedding belongs to.
    pub entity_id: String,
    /// Embedding model identifier.
    pub model: String,
    /// Vector dimension.
    pub dim: usize,
    /// Decoded `f32` vector.
    pub embedding: Vec<f32>,
    /// When the embedding was last updated.
    pub updated_at: DateTime<Utc>,
}

/// One vector search hit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorSearchHit {
    /// Matching entity id.
    pub entity_id: String,
    /// Semantic description, when an `ai_semantics` row exists.
    pub description: Option<String>,
    /// JSON-encoded tag array, when an `ai_semantics` row exists.
    pub tags_json: Option<String>,
    /// Semantic status, when an `ai_semantics` row exists.
    pub status: Option<AiSemanticStatus>,
    /// Semantic generation model, falling back to the embedding model.
    pub model: Option<String>,
    /// Model that produced the stored embedding.
    pub embedding_model: String,
    /// Cosine similarity score.
    pub score: f32,
}

/// Result of a vector search, including effective limit and backend.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorSearchResult {
    /// Effective limit after defaulting/clamping.
    pub limit: usize,
    /// Backend actually used for the search.
    pub backend: VecBackend,
    /// Hits ordered by descending similarity.
    pub results: Vec<VectorSearchHit>,
}
