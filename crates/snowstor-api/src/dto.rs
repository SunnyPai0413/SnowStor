//! Request and response data transfer objects for the SnowStor read-only API.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use snowstor_sidecar::{SemanticSearchResult, VectorSearchResult};

/// Accessibility of one storage directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathStatus {
    /// Filesystem path of the directory.
    pub path: String,
    /// Whether the directory exists and is readable.
    pub accessible: bool,
}

/// Storage path accessibility reported by `GET /v1/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageStatus {
    /// Data root directory.
    pub data_root: PathStatus,
    /// Content-addressed blob directory (`data_root/blobs`).
    pub blobs: PathStatus,
    /// Staging directory (`data_root/staging`).
    pub staging: PathStatus,
}

/// Response body for `GET /v1/health`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    /// `"ok"` when every storage path is accessible, otherwise `"degraded"`.
    pub status: String,
    /// Storage directory accessibility.
    pub storage: StorageStatus,
    /// SQLite schema migration version.
    pub schema_version: u32,
    /// Active vector backend (`sqlite-vec` or `deterministic-cosine`).
    pub vec_backend: String,
}

/// One item in an FTS5 semantic search response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticSearchItem {
    /// Matching entity id.
    pub entity_id: String,
    /// Semantic description.
    pub description: Option<String>,
    /// Tags parsed from `tags_json` (empty when absent or invalid).
    pub tags: Vec<String>,
    /// Semantic status (`pending` / `done` / `ignored`).
    pub status: String,
    /// Model that produced the semantic record.
    pub model: Option<String>,
    /// When the semantic record was last updated.
    pub updated_at: DateTime<Utc>,
}

/// Response body for `GET /v1/ai/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticSearchResponse {
    /// Effective limit after defaulting/clamping.
    pub limit: usize,
    /// Matching semantic records.
    pub results: Vec<SemanticSearchItem>,
}

impl From<SemanticSearchResult> for SemanticSearchResponse {
    fn from(result: SemanticSearchResult) -> Self {
        Self {
            limit: result.limit,
            results: result
                .results
                .into_iter()
                .map(|hit| SemanticSearchItem {
                    entity_id: hit.entity_id,
                    description: hit.description,
                    tags: parse_tags_json(hit.tags_json.as_deref()),
                    status: hit.status.as_str().to_string(),
                    model: hit.model,
                    updated_at: hit.updated_at,
                })
                .collect(),
        }
    }
}

/// Request body for `POST /v1/ai/search/vector`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorSearchRequest {
    /// Query vector; must be non-empty and contain only finite values.
    pub vector: Vec<f32>,
    /// Optional result limit (default `50`, clamped to `1..=200`).
    #[serde(default)]
    pub limit: Option<usize>,
}

/// One item in a vector search response.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorSearchItem {
    /// Matching entity id.
    pub entity_id: String,
    /// Semantic description, when present.
    pub description: Option<String>,
    /// Tags parsed from `tags_json` (empty when absent or invalid).
    pub tags: Vec<String>,
    /// Semantic status, when present.
    pub status: Option<String>,
    /// Semantic generation model, falling back to the embedding model.
    pub model: Option<String>,
    /// Model that produced the stored embedding.
    pub embedding_model: String,
    /// Cosine similarity score.
    pub score: f32,
}

/// Response body for `POST /v1/ai/search/vector`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VectorSearchResponse {
    /// Effective limit after defaulting/clamping.
    pub limit: usize,
    /// Backend actually used for the search.
    pub backend: String,
    /// Hits ordered by descending similarity.
    pub results: Vec<VectorSearchItem>,
}

impl From<VectorSearchResult> for VectorSearchResponse {
    fn from(result: VectorSearchResult) -> Self {
        Self {
            limit: result.limit,
            backend: result.backend.as_str().to_string(),
            results: result
                .results
                .into_iter()
                .map(|hit| VectorSearchItem {
                    entity_id: hit.entity_id,
                    description: hit.description,
                    tags: parse_tags_json(hit.tags_json.as_deref()),
                    status: hit.status.map(|status| status.as_str().to_string()),
                    model: hit.model,
                    embedding_model: hit.embedding_model,
                    score: hit.score,
                })
                .collect(),
        }
    }
}

fn parse_tags_json(tags_json: Option<&str>) -> Vec<String> {
    match tags_json {
        Some(raw) if !raw.trim().is_empty() => serde_json::from_str::<Vec<String>>(raw).unwrap_or_default(),
        _ => Vec::new(),
    }
}
