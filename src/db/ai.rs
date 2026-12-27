//! AI text semantics (`ai_semantics`) and FTS5 full-text search.
use anyhow::{bail, Result};
use chrono::Utc;
use rusqlite::{params, Row};

use super::vec::vec0_delete_conn;
use super::{entity_exists_conn, format_utc, parse_utc, query_all, query_opt, MetaDb};
use crate::model::{
    clamp_search_limit, AiSemanticInput, AiSemanticRecord, AiSemanticStatus, SemanticSearchResult,
    VecBackend,
};

type RawSemantic = (
    String,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    String,
);

fn select_semantic(row: &Row<'_>) -> rusqlite::Result<RawSemantic> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
    ))
}

fn semantic_from_raw(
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

impl MetaDb {
    pub fn upsert_ai_semantic(&self, input: &AiSemanticInput) -> Result<AiSemanticRecord> {
        let now = Utc::now();
        let conn = self.lock()?;
        if !entity_exists_conn(&conn, &input.entity_id)? {
            bail!("not found: entity {}", input.entity_id);
        }
        conn.execute(
            "INSERT INTO ai_semantics (entity_id, description, tags_json, status, model, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(entity_id) DO UPDATE SET
                 description = excluded.description,
                 tags_json = excluded.tags_json,
                 status = excluded.status,
                 model = excluded.model,
                 updated_at = excluded.updated_at",
            params![
                input.entity_id,
                input.description,
                input.tags_json,
                input.status.as_str(),
                input.model,
                format_utc(now)
            ],
        )?;
        Ok(AiSemanticRecord {
            entity_id: input.entity_id.clone(),
            description: input.description.clone(),
            tags_json: input.tags_json.clone(),
            status: input.status,
            model: input.model.clone(),
            updated_at: now,
        })
    }

    pub fn get_ai_semantic(&self, entity_id: &str) -> Result<Option<AiSemanticRecord>> {
        let conn = self.lock()?;
        query_opt(
            &conn,
            "SELECT entity_id, description, tags_json, status, model, updated_at
             FROM ai_semantics
             WHERE entity_id = ?1",
            params![entity_id],
            select_semantic,
        )?
        .map(semantic_from_raw)
        .transpose()
    }

    pub fn list_ai_semantics(&self) -> Result<Vec<AiSemanticRecord>> {
        self.list_ai_semantics_filtered(None)
    }

    pub fn list_ai_semantics_by_status(
        &self,
        status: AiSemanticStatus,
    ) -> Result<Vec<AiSemanticRecord>> {
        self.list_ai_semantics_filtered(Some(status))
    }

    fn list_ai_semantics_filtered(
        &self,
        status: Option<AiSemanticStatus>,
    ) -> Result<Vec<AiSemanticRecord>> {
        let conn = self.lock()?;
        query_all(
            &conn,
            "SELECT entity_id, description, tags_json, status, model, updated_at
             FROM ai_semantics
             WHERE (?1 IS NULL OR status = ?1)
             ORDER BY entity_id",
            params![status.map(AiSemanticStatus::as_str)],
            select_semantic,
        )?
        .into_iter()
        .map(semantic_from_raw)
        .collect()
    }

    pub fn list_ai_pending(&self) -> Result<Vec<AiSemanticRecord>> {
        self.list_ai_semantics_by_status(AiSemanticStatus::Pending)
    }

    /// Atomically remove an entity's text semantics, stored embedding, and `vec0` index entry.
    pub fn delete_ai_semantic(&self, entity_id: &str) -> Result<bool> {
        self.with_tx(|tx| {
            let semantic_deleted = tx.execute(
                "DELETE FROM ai_semantics WHERE entity_id = ?1",
                params![entity_id],
            )?;
            let embedding_deleted = tx.execute(
                "DELETE FROM ai_semantics_embeddings WHERE entity_id = ?1",
                params![entity_id],
            )?;
            if self.vec_backend == VecBackend::SqliteVec {
                vec0_delete_conn(tx, entity_id)?;
            }
            Ok(semantic_deleted > 0 || embedding_deleted > 0)
        })
    }

    pub fn search_semantics(
        &self,
        query: &str,
        limit: Option<usize>,
    ) -> Result<SemanticSearchResult> {
        let effective_limit = clamp_search_limit(limit);
        let match_query: String = query
            .split_whitespace()
            .map(|token| format!("\"{}\"", token.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(" ");
        if match_query.is_empty() {
            return Ok(SemanticSearchResult {
                limit: effective_limit,
                results: Vec::new(),
            });
        }
        let conn = self.lock()?;
        let rows = query_all(
            &conn,
            "SELECT s.entity_id, s.description, s.tags_json, s.status, s.model, s.updated_at
             FROM ai_semantics_fts
             JOIN ai_semantics s ON s.entity_id = ai_semantics_fts.entity_id
             WHERE ai_semantics_fts MATCH ?1
             ORDER BY rank
             LIMIT ?2",
            params![match_query, effective_limit as i64],
            select_semantic,
        )?;
        let results = rows
            .into_iter()
            .map(semantic_from_raw)
            .collect::<Result<Vec<_>>>()?;
        Ok(SemanticSearchResult {
            limit: effective_limit,
            results,
        })
    }
}
