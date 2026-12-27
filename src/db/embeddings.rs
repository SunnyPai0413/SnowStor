//! AI semantics, FTS5 search, external embeddings, and vector search.
use anyhow::{bail, Result};
use chrono::Utc;
use rusqlite::{params, Connection, Row, Transaction, TransactionBehavior};
use tracing::warn;

use super::vec0::{
    collect_vec0_candidates, cosine_similarity, decode_embedding_f32_le, encode_embedding_f32_le,
    normalize_embedding_f32, vec0_delete_conn, vec0_search_k, vec0_upsert_conn, VEC0_DIMENSION,
};
use super::*;
use crate::model::{
    clamp_search_limit, AiSemanticEmbeddingRecord, AiSemanticInput, AiSemanticRecord,
    AiSemanticStatus, SemanticSearchHit, SemanticSearchResult, VecBackend, VectorSearchHit,
    VectorSearchResult,
};

type RawSemantic = (
    String,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    String,
);
type RawEmbedding = (String, String, i64, Vec<u8>, String);

fn select_semantic(r: &Row<'_>) -> rusqlite::Result<RawSemantic> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
    ))
}
fn select_embedding(r: &Row<'_>) -> rusqlite::Result<RawEmbedding> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
}
fn ai_from_raw(
    (entity_id, description, tags_json, status, model, updated_at): RawSemantic,
) -> Result<AiSemanticRecord> {
    Ok(AiSemanticRecord {
        entity_id,
        description,
        tags_json,
        status: status.parse()?,
        model,
        updated_at: parse_utc(&updated_at, "ai_semantics.updated_at")?,
    })
}
fn get_ai_semantic_conn(conn: &Connection, entity_id: &str) -> Result<Option<AiSemanticRecord>> {
    let raw = query_opt(
        conn,
        "SELECT entity_id, description, tags_json, status, model, updated_at FROM ai_semantics WHERE entity_id = ?1",
        params![entity_id],
        select_semantic,
    )?;
    raw.map(ai_from_raw).transpose()
}
fn list_ai_semantics_conn(
    conn: &Connection,
    status: Option<AiSemanticStatus>,
) -> Result<Vec<AiSemanticRecord>> {
    let raw = query_all(
        conn,
        "SELECT entity_id, description, tags_json, status, model, updated_at FROM ai_semantics
         WHERE (?1 IS NULL OR status = ?1) ORDER BY entity_id",
        params![status.map(AiSemanticStatus::as_str)],
        select_semantic,
    )?;
    raw.into_iter().map(ai_from_raw).collect()
}
fn embedding_from_raw(raw: RawEmbedding) -> Result<AiSemanticEmbeddingRecord> {
    let (entity_id, model, dim, bytes, updated_at) = raw;
    let dim = usize::try_from(dim)
        .map_err(|_| anyhow::anyhow!("invalid database data: invalid embedding dim {dim}"))?;
    if dim == 0 {
        bail!("invalid database data: embedding dim must be positive");
    }
    let embedding = decode_embedding_f32_le(&bytes)?;
    if embedding.len() != dim {
        bail!(
            "invalid database data: embedding dim {dim} but {} values",
            embedding.len()
        );
    }
    Ok(AiSemanticEmbeddingRecord {
        entity_id,
        model,
        dim,
        embedding,
        updated_at: parse_utc(&updated_at, "ai_semantics_embeddings.updated_at")?,
    })
}
fn get_embedding_conn(
    conn: &Connection,
    entity_id: &str,
) -> Result<Option<AiSemanticEmbeddingRecord>> {
    let raw = query_opt(
        conn,
        "SELECT entity_id, model, dim, embedding_f32, updated_at FROM ai_semantics_embeddings WHERE entity_id = ?1",
        params![entity_id],
        select_embedding,
    )?;
    raw.map(embedding_from_raw).transpose()
}
fn sort_hits(hits: &mut [VectorSearchHit]) {
    hits.sort_by(|l, r| {
        r.score
            .total_cmp(&l.score)
            .then_with(|| l.entity_id.cmp(&r.entity_id))
    });
}
#[allow(clippy::too_many_arguments)]
fn hit_from_parts(
    entity_id: String,
    embedding_model: String,
    dim: i64,
    bytes: &[u8],
    description: Option<String>,
    tags_json: Option<String>,
    status: Option<String>,
    sem_model: Option<String>,
    query: &[f32],
) -> Option<VectorSearchHit> {
    let Ok(dim) = usize::try_from(dim) else {
        warn!("skipping embedding for {entity_id}: invalid dim {dim}");
        return None;
    };
    let embedding = match decode_embedding_f32_le(bytes) {
        Ok(v) => v,
        Err(e) => {
            warn!("skipping embedding for {entity_id}: {e}");
            return None;
        }
    };
    if dim == 0 || embedding.len() != dim || embedding.len() != query.len() {
        return None;
    }
    let status = match status {
        Some(v) => match v.parse::<AiSemanticStatus>() {
            Ok(s) => Some(s),
            Err(e) => {
                warn!("skipping embedding for {entity_id}: {e}");
                return None;
            }
        },
        None => None,
    };
    let score = cosine_similarity(query, &embedding);
    let model = sem_model.or_else(|| Some(embedding_model.clone()));
    Some(VectorSearchHit {
        entity_id,
        description,
        tags_json,
        status,
        model,
        embedding_model,
        score,
    })
}
fn vector_hits_for_ids_conn(
    conn: &Connection,
    ids: &[String],
    query: &[f32],
) -> Result<Vec<VectorSearchHit>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let placeholders = vec!["?"; ids.len()].join(",");
    let sql = format!(
        "SELECT e.entity_id, e.model, e.dim, e.embedding_f32, s.description, s.tags_json, s.status, s.model
         FROM ai_semantics_embeddings e
         LEFT JOIN ai_semantics s ON s.entity_id = e.entity_id
         WHERE e.entity_id IN ({placeholders})"
    );
    let rows = query_all(conn, &sql, rusqlite::params_from_iter(ids.iter()), |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, i64>(2)?,
            r.get::<_, Vec<u8>>(3)?,
            r.get::<_, Option<String>>(4)?,
            r.get::<_, Option<String>>(5)?,
            r.get::<_, Option<String>>(6)?,
            r.get::<_, Option<String>>(7)?,
        ))
    })?;
    let mut hits = Vec::new();
    for (entity_id, embedding_model, dim, bytes, description, tags_json, status, sem_model) in rows
    {
        if let Some(hit) = hit_from_parts(
            entity_id,
            embedding_model,
            dim,
            &bytes,
            description,
            tags_json,
            status,
            sem_model,
            query,
        ) {
            hits.push(hit);
        }
    }
    sort_hits(&mut hits);
    Ok(hits)
}
fn vector_search_fallback_conn(
    conn: &Connection,
    query: &[f32],
    limit: usize,
) -> Result<Vec<VectorSearchHit>> {
    let rows = query_all(
        conn,
        "SELECT e.entity_id, e.model, e.dim, e.embedding_f32, s.description, s.tags_json, s.status, s.model
         FROM ai_semantics_embeddings e LEFT JOIN ai_semantics s ON s.entity_id = e.entity_id
         ORDER BY e.entity_id",
        [],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Vec<u8>>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<String>>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, Option<String>>(7)?,
            ))
        },
    )?;
    let mut scored = Vec::new();
    for (entity_id, embedding_model, dim, bytes, description, tags_json, status, sem_model) in rows
    {
        if let Some(hit) = hit_from_parts(
            entity_id,
            embedding_model,
            dim,
            &bytes,
            description,
            tags_json,
            status,
            sem_model,
            query,
        ) {
            scored.push(hit);
        }
    }
    sort_hits(&mut scored);
    scored.truncate(limit);
    Ok(scored)
}
fn build_fts_match_query(query: &str) -> String {
    query
        .split_whitespace()
        .map(|t| format!("\"{}\"", t.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" ")
}

impl MetaDb {
    pub fn upsert_ai_semantic(&self, input: &AiSemanticInput) -> Result<AiSemanticRecord> {
        let at = Utc::now();
        let conn = self.lock()?;
        if !entity_exists_conn(&conn, &input.entity_id)? {
            bail!("not found: entity {}", input.entity_id);
        }
        conn.execute(
            "INSERT INTO ai_semantics (entity_id, description, tags_json, status, model, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(entity_id) DO UPDATE SET description = excluded.description, tags_json = excluded.tags_json, status = excluded.status, model = excluded.model, updated_at = excluded.updated_at",
            params![
                input.entity_id,
                input.description,
                input.tags_json,
                input.status.as_str(),
                input.model,
                format_utc(at)
            ],
        )?;
        Ok(AiSemanticRecord {
            entity_id: input.entity_id.clone(),
            description: input.description.clone(),
            tags_json: input.tags_json.clone(),
            status: input.status,
            model: input.model.clone(),
            updated_at: at,
        })
    }
    pub fn get_ai_semantic(&self, entity_id: &str) -> Result<Option<AiSemanticRecord>> {
        let conn = self.lock()?;
        get_ai_semantic_conn(&conn, entity_id)
    }
    pub fn list_ai_semantics(&self) -> Result<Vec<AiSemanticRecord>> {
        let conn = self.lock()?;
        list_ai_semantics_conn(&conn, None)
    }
    pub fn list_ai_semantics_by_status(
        &self,
        status: AiSemanticStatus,
    ) -> Result<Vec<AiSemanticRecord>> {
        let conn = self.lock()?;
        list_ai_semantics_conn(&conn, Some(status))
    }
    pub fn list_ai_pending(&self) -> Result<Vec<AiSemanticRecord>> {
        self.list_ai_semantics_by_status(AiSemanticStatus::Pending)
    }
    pub fn delete_ai_semantic(&self, entity_id: &str) -> Result<bool> {
        let conn = self.lock()?;
        Ok(conn.execute(
            "DELETE FROM ai_semantics WHERE entity_id = ?1",
            params![entity_id],
        )? > 0)
    }
    pub fn search_semantics(
        &self,
        query: &str,
        limit: Option<usize>,
    ) -> Result<SemanticSearchResult> {
        let effective = clamp_search_limit(limit);
        let match_query = build_fts_match_query(query);
        if match_query.is_empty() {
            return Ok(SemanticSearchResult {
                limit: effective,
                results: Vec::new(),
            });
        }
        let conn = self.lock()?;
        let raw = query_all(
            &conn,
            "SELECT s.entity_id, s.description, s.tags_json, s.status, s.model, s.updated_at
             FROM ai_semantics_fts JOIN ai_semantics s ON s.entity_id = ai_semantics_fts.entity_id
             WHERE ai_semantics_fts MATCH ?1 ORDER BY rank LIMIT ?2",
            params![match_query, effective as i64],
            select_semantic,
        )?;
        let mut results = Vec::with_capacity(raw.len());
        for (entity_id, description, tags_json, status, model, updated_at) in raw {
            results.push(SemanticSearchHit {
                entity_id,
                description,
                tags_json,
                status: status.parse()?,
                model,
                updated_at: parse_utc(&updated_at, "ai_semantics.updated_at")?,
            });
        }
        Ok(SemanticSearchResult {
            limit: effective,
            results,
        })
    }
    pub fn store_embedding(
        &self,
        entity_id: &str,
        model: &str,
        embedding: &[f32],
    ) -> Result<AiSemanticEmbeddingRecord> {
        let at = Utc::now();
        let embedding = normalize_embedding_f32(embedding)?;
        let bytes = encode_embedding_f32_le(&embedding)?;
        let conn = self.lock()?;
        self.refresh_vec_backend(&conn);
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        if !entity_exists_conn(&tx, entity_id)? {
            bail!("not found: entity {entity_id}");
        }
        tx.execute(
            "INSERT INTO ai_semantics_embeddings (entity_id, model, dim, embedding_f32, updated_at) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(entity_id) DO UPDATE SET model = excluded.model, dim = excluded.dim, embedding_f32 = excluded.embedding_f32, updated_at = excluded.updated_at",
            params![entity_id, model, embedding.len() as i64, &bytes, format_utc(at)],
        )?;
        if self.current_vec_backend() == VecBackend::SqliteVec {
            if embedding.len() == VEC0_DIMENSION {
                vec0_upsert_conn(&tx, entity_id, &bytes)?;
            } else {
                vec0_delete_conn(&tx, entity_id)?;
            }
        }
        tx.commit()?;
        Ok(AiSemanticEmbeddingRecord {
            entity_id: entity_id.to_string(),
            model: model.to_string(),
            dim: embedding.len(),
            embedding,
            updated_at: at,
        })
    }
    pub fn get_embedding(&self, entity_id: &str) -> Result<Option<AiSemanticEmbeddingRecord>> {
        let conn = self.lock()?;
        get_embedding_conn(&conn, entity_id)
    }
    pub fn list_embeddings(&self) -> Result<Vec<AiSemanticEmbeddingRecord>> {
        let conn = self.lock()?;
        let raw = query_all(
            &conn,
            "SELECT entity_id, model, dim, embedding_f32, updated_at FROM ai_semantics_embeddings ORDER BY entity_id",
            [],
            select_embedding,
        )?;
        raw.into_iter().map(embedding_from_raw).collect()
    }
    pub fn delete_embedding(&self, entity_id: &str) -> Result<bool> {
        let conn = self.lock()?;
        self.refresh_vec_backend(&conn);
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let deleted = tx.execute(
            "DELETE FROM ai_semantics_embeddings WHERE entity_id = ?1",
            params![entity_id],
        )?;
        if self.current_vec_backend() == VecBackend::SqliteVec {
            vec0_delete_conn(&tx, entity_id)?;
        }
        tx.commit()?;
        Ok(deleted > 0)
    }
    pub fn search_vector(&self, query: &[f32], limit: Option<usize>) -> Result<VectorSearchResult> {
        let effective = clamp_search_limit(limit);
        let query = normalize_embedding_f32(query)?;
        let conn = self.lock()?;
        self.refresh_vec_backend(&conn);
        if self.current_vec_backend() == VecBackend::SqliteVec && query.len() == VEC0_DIMENSION {
            let bytes = encode_embedding_f32_le(&query)?;
            let total: i64 =
                conn.query_row("SELECT COUNT(*) FROM ai_semantics_vec", [], |r| r.get(0))?;
            let total = usize::try_from(total)
                .map_err(|_| anyhow::anyhow!("invalid database data: negative vec0 row count"))?;
            let candidates =
                collect_vec0_candidates(total, effective, |k| vec0_search_k(&conn, &bytes, k));
            match candidates {
                Ok(candidates) => {
                    let ids: Vec<String> = candidates
                        .into_iter()
                        .map(|candidate| candidate.entity_id)
                        .collect();
                    match vector_hits_for_ids_conn(&conn, &ids, &query) {
                        Ok(mut results) => {
                            results.truncate(effective);
                            return Ok(VectorSearchResult {
                                limit: effective,
                                backend: VecBackend::SqliteVec,
                                results,
                            });
                        }
                        Err(error) => {
                            warn!("sqlite-vec hydration failed, falling back to cosine: {error}")
                        }
                    }
                }
                Err(error) => warn!("sqlite-vec search failed, falling back to cosine: {error}"),
            }
        }
        let results = vector_search_fallback_conn(&conn, &query, effective)?;
        Ok(VectorSearchResult {
            limit: effective,
            backend: VecBackend::ExactCosine,
            results,
        })
    }
}
