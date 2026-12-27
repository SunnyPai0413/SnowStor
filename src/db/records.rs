//! Serializable database record types.
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::model::{AiSemanticStatus, BlobHash, EntityKind, EntityMeta, VecBackend};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlitePragmaStatus {
    pub journal_mode: String,
    pub synchronous: i64,
    pub foreign_keys: bool,
    pub busy_timeout: i64,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaMigrationRecord {
    pub version: u32,
    pub applied_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRecord {
    pub hash: BlobHash,
    pub size: u64,
    pub created_at: DateTime<Utc>,
    pub verified_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityRecord {
    pub id: String,
    pub kind: EntityKind,
    pub blob_hash: Option<BlobHash>,
    pub meta: EntityMeta,
    pub meta_json: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEntityInput {
    pub id: Option<String>,
    pub kind: EntityKind,
    pub blob_hash: Option<BlobHash>,
    pub meta_json: String,
}
impl NewEntityInput {
    pub fn new(kind: EntityKind, meta_json: impl Into<String>) -> Self {
        Self {
            id: None,
            kind,
            blob_hash: None,
            meta_json: meta_json.into(),
        }
    }
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }
    pub fn with_blob_hash(mut self, h: BlobHash) -> Self {
        self.blob_hash = Some(h);
        self
    }
    pub fn from_meta(
        kind: EntityKind,
        meta: &EntityMeta,
        blob_hash: Option<BlobHash>,
    ) -> Result<Self> {
        let mut input = Self::new(kind, meta.to_json()?);
        input.blob_hash = blob_hash;
        Ok(input)
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityVersionRecord {
    pub entity_id: String,
    pub version: i64,
    pub blob_hash: BlobHash,
    pub created_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntityRelationRecord {
    pub parent_id: String,
    pub child_id: String,
    pub rel_name: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeRecord {
    pub id: i64,
    pub name: String,
    pub created_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeEntryRecord {
    pub tree_id: i64,
    pub virtual_path: String,
    pub entity_id: Option<String>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestClueInput {
    pub source_host: String,
    pub orig_path: String,
    pub mtime: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestClueRecord {
    pub id: String,
    pub entity_id: String,
    pub source_host: String,
    pub orig_path: String,
    pub mtime: DateTime<Utc>,
    pub ingested_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorStateInput {
    pub source_id: String,
    pub rel_path: String,
    pub size: u64,
    pub mtime: DateTime<Utc>,
    pub blob_hash: BlobHash,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MirrorStateRecord {
    pub source_id: String,
    pub rel_path: String,
    pub size: u64,
    pub mtime: DateTime<Utc>,
    pub blob_hash: BlobHash,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestBatchItem {
    pub tree_name: String,
    pub virtual_path: String,
    pub kind: EntityKind,
    pub blob_hash: Option<BlobHash>,
    pub blob_size: Option<u64>,
    pub meta_json: String,
    pub source_id: Option<String>,
    pub rel_path: Option<String>,
    pub clue: Option<IngestClueInput>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestItemOutcome {
    pub virtual_path: String,
    pub entity_id: String,
    pub entity_created: bool,
    pub version: Option<i64>,
    pub blob_created: bool,
    pub clue_id: Option<String>,
    pub mirror_updated: bool,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngestBatchResult {
    pub items: Vec<IngestItemOutcome>,
    pub blobs_created: usize,
    pub blobs_existing: usize,
    pub entities_created: usize,
    pub entities_updated: usize,
    pub versions_appended: usize,
    pub clues_recorded: usize,
    pub mirror_states_updated: usize,
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrphanGcReport {
    pub total_orphans: usize,
    pub eligible_orphans: usize,
    pub pruned_entities: usize,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AiSemanticInput {
    pub entity_id: String,
    pub description: Option<String>,
    pub tags_json: Option<String>,
    pub status: AiSemanticStatus,
    pub model: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AiSemanticRecord {
    pub entity_id: String,
    pub description: Option<String>,
    pub tags_json: Option<String>,
    pub status: AiSemanticStatus,
    pub model: Option<String>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticSearchHit {
    pub entity_id: String,
    pub description: Option<String>,
    pub tags_json: Option<String>,
    pub status: AiSemanticStatus,
    pub model: Option<String>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticSearchResult {
    pub limit: usize,
    pub results: Vec<SemanticSearchHit>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AiSemanticEmbeddingRecord {
    pub entity_id: String,
    pub model: String,
    pub dim: usize,
    pub embedding: Vec<f32>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorSearchHit {
    pub entity_id: String,
    pub description: Option<String>,
    pub tags_json: Option<String>,
    pub status: Option<AiSemanticStatus>,
    pub model: Option<String>,
    pub embedding_model: String,
    pub score: f32,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorSearchResult {
    pub limit: usize,
    pub backend: VecBackend,
    pub results: Vec<VectorSearchHit>,
}
