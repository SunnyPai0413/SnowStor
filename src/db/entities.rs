//! Blobs, entities, ingestion batches, mirror state, and orphan GC.
use std::collections::BTreeSet;

use anyhow::{bail, Result};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, Row};

use super::batch::{create_entity_conn, ingest_item_conn};
use super::vec::vec0_delete_conn;
use super::*;
use crate::model::{
    clamp_search_limit, AiSemanticInput, AiSemanticRecord, AiSemanticStatus, BlobRecord,
    EntityKind, EntityRecord, EntityVersionRecord, IngestBatchItem, IngestBatchResult,
    IngestClueRecord, MirrorStateInput, MirrorStateRecord, NewEntityInput, OrphanGcReport,
    SemanticSearchHit, SemanticSearchResult, VecBackend,
};

type RawBlob = (String, i64, String, String);
type RawClue = (String, String, String, String, String, String);
type RawMirror = (String, String, i64, String, String, String);

fn select_blob(r: &Row<'_>) -> rusqlite::Result<RawBlob> {
    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
}
fn select_clue(r: &Row<'_>) -> rusqlite::Result<RawClue> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
    ))
}
fn select_mirror(r: &Row<'_>) -> rusqlite::Result<RawMirror> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
    ))
}
fn blob_from_raw((hash, size, created_at, verified_at): RawBlob) -> Result<BlobRecord> {
    Ok(BlobRecord {
        hash: parse_blob_hash_str(&hash, "blobs.hash")?,
        size: size_from_i64(size)?,
        created_at: parse_utc(&created_at, "blobs.created_at")?,
        verified_at: parse_utc(&verified_at, "blobs.verified_at")?,
    })
}
fn clue_from_raw(raw: RawClue) -> Result<IngestClueRecord> {
    let (id, entity_id, source_host, orig_path, mtime, ingested_at) = raw;
    Ok(IngestClueRecord {
        id,
        entity_id,
        source_host,
        orig_path,
        mtime: parse_utc(&mtime, "ingest_clues.mtime")?,
        ingested_at: parse_utc(&ingested_at, "ingest_clues.ingested_at")?,
    })
}
fn mirror_from_raw(raw: RawMirror) -> Result<MirrorStateRecord> {
    let (source_id, rel_path, size, mtime, blob_hash, updated_at) = raw;
    Ok(MirrorStateRecord {
        source_id,
        rel_path,
        size: size_from_i64(size)?,
        mtime: parse_utc(&mtime, "mirror_state.mtime")?,
        blob_hash: parse_blob_hash_str(&blob_hash, "mirror_state.blob_hash")?,
        updated_at: parse_utc(&updated_at, "mirror_state.updated_at")?,
    })
}
fn version_from_raw(raw: (String, i64, String, String)) -> Result<EntityVersionRecord> {
    let (entity_id, version, blob_hash, created_at) = raw;
    Ok(EntityVersionRecord {
        entity_id,
        version,
        blob_hash: parse_blob_hash_str(&blob_hash, "entity_versions.blob_hash")?,
        created_at: parse_utc(&created_at, "entity_versions.created_at")?,
    })
}
fn list_blob_records_conn(conn: &Connection) -> Result<Vec<BlobRecord>> {
    let raw = query_all(
        conn,
        "SELECT hash, size, created_at, verified_at FROM blobs ORDER BY hash",
        [],
        select_blob,
    )?;
    raw.into_iter().map(blob_from_raw).collect()
}
fn list_clues_conn(conn: &Connection, entity_id: Option<&str>) -> Result<Vec<IngestClueRecord>> {
    let raw = query_all(
        conn,
        "SELECT id, entity_id, source_host, orig_path, mtime, ingested_at FROM ingest_clues
         WHERE (?1 IS NULL OR entity_id = ?1) ORDER BY ingested_at, id",
        params![entity_id],
        select_clue,
    )?;
    raw.into_iter().map(clue_from_raw).collect()
}
pub(super) fn get_mirror_state_conn(
    conn: &Connection,
    source: &str,
    rel: &str,
) -> Result<Option<MirrorStateRecord>> {
    let raw = query_opt(
        conn,
        "SELECT source_id, rel_path, size, mtime, blob_hash, updated_at FROM mirror_state WHERE source_id = ?1 AND rel_path = ?2",
        params![source, rel],
        select_mirror,
    )?;
    raw.map(mirror_from_raw).transpose()
}
pub(super) fn upsert_mirror_state_conn(
    conn: &Connection,
    input: &MirrorStateInput,
    at: DateTime<Utc>,
) -> Result<MirrorStateRecord> {
    if get_raw_blob_conn(conn, &input.blob_hash)?.is_none() {
        bail!("not found: blob {}", input.blob_hash);
    }
    conn.execute(
        "INSERT INTO mirror_state (source_id, rel_path, size, mtime, blob_hash, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(source_id, rel_path) DO UPDATE SET size = excluded.size, mtime = excluded.mtime, blob_hash = excluded.blob_hash, updated_at = excluded.updated_at",
        params![
            input.source_id,
            input.rel_path,
            size_to_i64(input.size)?,
            format_utc(input.mtime),
            input.blob_hash.as_str(),
            format_utc(at)
        ],
    )?;
    Ok(MirrorStateRecord {
        source_id: input.source_id.clone(),
        rel_path: input.rel_path.clone(),
        size: input.size,
        mtime: input.mtime,
        blob_hash: input.blob_hash.clone(),
        updated_at: at,
    })
}
pub(super) fn active_blob_hashes_conn(conn: &Connection) -> Result<BTreeSet<BlobHash>> {
    let rows = query_all(
        conn,
        "SELECT blob_hash FROM entities WHERE blob_hash IS NOT NULL
         UNION SELECT blob_hash FROM entity_versions WHERE blob_hash IS NOT NULL ORDER BY blob_hash",
        [],
        |r| r.get::<_, String>(0),
    )?;
    rows.into_iter()
        .map(|h| parse_blob_hash_str(&h, "active blob hash"))
        .collect()
}
fn orphan_entities_conn(conn: &Connection) -> Result<Vec<EntityRecord>> {
    let raw = query_all(
        conn,
        "SELECT e.id, e.kind, e.blob_hash, e.meta_json, e.created_at, e.updated_at FROM entities e
         WHERE NOT EXISTS (SELECT 1 FROM tree_entries t WHERE t.entity_id = e.id)
           AND NOT EXISTS (SELECT 1 FROM entity_relations r WHERE r.parent_id = e.id OR r.child_id = e.id)
         ORDER BY e.id",
        [],
        select_entity,
    )?;
    raw.into_iter().map(entity_from_raw).collect()
}

impl MetaDb {
    pub fn record_blob(&self, hash: &BlobHash, size: u64) -> Result<BlobRecord> {
        Ok(ensure_blob_conn(&*self.lock()?, hash, size, Utc::now())?.0)
    }
    pub fn get_blob(&self, hash: &BlobHash) -> Result<Option<BlobRecord>> {
        let raw = get_raw_blob_conn(&*self.lock()?, hash)?;
        raw.map(blob_from_raw).transpose()
    }
    pub fn list_blobs(&self) -> Result<Vec<BlobRecord>> {
        list_blob_records_conn(&*self.lock()?)
    }
    pub fn active_blob_hashes(&self) -> Result<BTreeSet<BlobHash>> {
        active_blob_hashes_conn(&*self.lock()?)
    }
    pub fn list_inactive_blobs(&self) -> Result<Vec<BlobRecord>> {
        let conn = self.lock()?;
        let active = active_blob_hashes_conn(&conn)?;
        let blobs = list_blob_records_conn(&conn)?;
        let inactive = blobs.into_iter().filter(|b| !active.contains(&b.hash));
        Ok(inactive.collect())
    }
    pub fn delete_blob(&self, hash: &BlobHash) -> Result<bool> {
        self.with_tx(|tx| {
            if active_blob_hashes_conn(tx)?.contains(hash) {
                bail!("invalid database data: cannot delete active blob {hash}");
            }
            let h = hash.as_str();
            tx.execute("DELETE FROM mirror_state WHERE blob_hash = ?1", params![h])?;
            let deleted = tx.execute("DELETE FROM blobs WHERE hash = ?1", params![h])?;
            Ok(deleted > 0)
        })
    }
    pub fn create_entity(&self, input: NewEntityInput) -> Result<EntityRecord> {
        let at = Utc::now();
        self.with_tx(|tx| create_entity_conn(tx, &input, at))
    }
    pub fn get_entity(&self, id: &str) -> Result<Option<EntityRecord>> {
        get_entity_conn(&*self.lock()?, id)
    }
    pub fn list_entities(&self) -> Result<Vec<EntityRecord>> {
        let raw = query_all(
            &*self.lock()?,
            "SELECT id, kind, blob_hash, meta_json, created_at, updated_at FROM entities ORDER BY id",
            [],
            select_entity,
        )?;
        raw.into_iter().map(entity_from_raw).collect()
    }
    pub fn update_entity_meta(&self, id: &str, meta_json: &str) -> Result<EntityRecord> {
        let at = format_utc(Utc::now());
        self.with_tx(|tx| {
            let existing = get_entity_conn(tx, id)?
                .ok_or_else(|| anyhow::anyhow!("not found: entity {id}"))?;
            let (_, canonical) = validate_meta_json(meta_json, existing.kind)?;
            tx.execute(
                "UPDATE entities SET meta_json = ?1, updated_at = ?2 WHERE id = ?3",
                params![canonical, at, id],
            )?;
            get_entity_conn(tx, id)?.ok_or_else(|| anyhow::anyhow!("not found: entity {id}"))
        })
    }
    pub fn replace_entity_blob(
        &self,
        id: &str,
        hash: &BlobHash,
        size: u64,
        meta_json: &str,
    ) -> Result<EntityVersionRecord> {
        let at = Utc::now();
        let created = format_utc(at);
        self.with_tx(|tx| {
            let existing = get_entity_conn(tx, id)?
                .ok_or_else(|| anyhow::anyhow!("not found: entity {id}"))?;
            if existing.kind != EntityKind::File {
                bail!("invalid database data: entity {id} is not a file entity");
            }
            let (_, canonical) = validate_meta_json(meta_json, EntityKind::File)?;
            ensure_blob_conn(tx, hash, size, at)?;
            let next: i64 = tx.query_row(
                "SELECT COALESCE(MAX(version), 0) + 1 FROM entity_versions WHERE entity_id = ?1",
                params![id],
                |r| r.get(0),
            )?;
            let h = hash.as_str();
            tx.execute(
                "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at) VALUES (?1, ?2, ?3, ?4)",
                params![id, next, h, created],
            )?;
            tx.execute(
                "UPDATE entities SET blob_hash = ?1, meta_json = ?2, updated_at = ?3 WHERE id = ?4",
                params![h, canonical, created, id],
            )?;
            tx.execute(
                "UPDATE tree_entries SET updated_at = ?1 WHERE entity_id = ?2",
                params![created, id],
            )?;
            Ok(EntityVersionRecord {
                entity_id: id.to_string(),
                version: next,
                blob_hash: hash.clone(),
                created_at: at,
            })
        })
    }
    pub fn list_entity_versions(&self, id: &str) -> Result<Vec<EntityVersionRecord>> {
        let conn = self.lock()?;
        let raw = query_all(
            &conn,
            "SELECT entity_id, version, blob_hash, created_at FROM entity_versions WHERE entity_id = ?1 ORDER BY version",
            params![id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;
        raw.into_iter().map(version_from_raw).collect()
    }
    pub fn list_ingest_clues(&self) -> Result<Vec<IngestClueRecord>> {
        list_clues_conn(&*self.lock()?, None)
    }
    pub fn list_ingest_clues_for_entity(&self, id: &str) -> Result<Vec<IngestClueRecord>> {
        list_clues_conn(&*self.lock()?, Some(id))
    }
    pub fn get_ingest_clue(&self, id: &str) -> Result<Option<IngestClueRecord>> {
        let sql = "SELECT id, entity_id, source_host, orig_path, mtime, ingested_at FROM ingest_clues WHERE id = ?1";
        let raw = query_opt(&*self.lock()?, sql, params![id], select_clue)?;
        raw.map(clue_from_raw).transpose()
    }
    pub fn get_mirror_state(&self, source: &str, rel: &str) -> Result<Option<MirrorStateRecord>> {
        get_mirror_state_conn(&*self.lock()?, source, rel)
    }
    pub fn list_mirror_state(&self, source: &str) -> Result<Vec<MirrorStateRecord>> {
        let raw = query_all(
            &*self.lock()?,
            "SELECT source_id, rel_path, size, mtime, blob_hash, updated_at FROM mirror_state WHERE source_id = ?1 ORDER BY rel_path",
            params![source],
            select_mirror,
        )?;
        raw.into_iter().map(mirror_from_raw).collect()
    }
    pub fn is_mirror_unchanged(
        &self,
        source: &str,
        rel: &str,
        size: u64,
        mtime: DateTime<Utc>,
    ) -> Result<bool> {
        Ok(self
            .get_mirror_state(source, rel)?
            .is_some_and(|r| r.size == size && r.mtime == mtime))
    }
    pub fn upsert_mirror_state(&self, input: &MirrorStateInput) -> Result<MirrorStateRecord> {
        let at = Utc::now();
        self.with_tx(|tx| upsert_mirror_state_conn(tx, input, at))
    }
    pub fn remove_mirror_state(&self, source: &str, rel: &str) -> Result<bool> {
        let conn = self.lock()?;
        Ok(conn.execute(
            "DELETE FROM mirror_state WHERE source_id = ?1 AND rel_path = ?2",
            params![source, rel],
        )? > 0)
    }
    pub fn ingest_batch(&self, items: &[IngestBatchItem]) -> Result<IngestBatchResult> {
        let at = Utc::now();
        self.with_tx(|tx| {
            let mut result = IngestBatchResult::default();
            for item in items {
                let outcome = ingest_item_conn(tx, item, at)?;
                if item.blob_hash.is_some() {
                    if outcome.blob_created {
                        result.blobs_created += 1;
                    } else {
                        result.blobs_existing += 1;
                    }
                }
                if outcome.entity_created {
                    result.entities_created += 1;
                } else {
                    result.entities_updated += 1;
                }
                if outcome.version.is_some() {
                    result.versions_appended += 1;
                }
                if outcome.clue_id.is_some() {
                    result.clues_recorded += 1;
                }
                if outcome.mirror_updated {
                    result.mirror_states_updated += 1;
                }
                result.items.push(outcome);
            }
            Ok(result)
        })
    }
    pub fn list_orphan_entities(&self) -> Result<Vec<EntityRecord>> {
        orphan_entities_conn(&*self.lock()?)
    }
    pub fn gc_orphan_entities(
        &self,
        prune: bool,
        now: DateTime<Utc>,
        grace: Duration,
    ) -> Result<OrphanGcReport> {
        let cutoff = now
            .checked_sub_signed(grace)
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
        if !prune {
            let conn = self.lock()?;
            let orphans = orphan_entities_conn(&conn)?;
            let eligible = orphans.iter().filter(|e| e.created_at < cutoff).count();
            return Ok(OrphanGcReport {
                total_orphans: orphans.len(),
                eligible_orphans: eligible,
                pruned_entities: 0,
            });
        }
        self.with_tx(|tx| {
            let backend = self.vec_backend;
            let orphans = orphan_entities_conn(tx)?;
            let total = orphans.len();
            let eligible: Vec<EntityRecord> = orphans
                .into_iter()
                .filter(|e| e.created_at < cutoff)
                .collect();
            let mut pruned = 0usize;
            for entity in &eligible {
                if backend == VecBackend::SqliteVec {
                    vec0_delete_conn(tx, &entity.id)?;
                }
                for sql in [
                    "DELETE FROM ai_semantics_embeddings WHERE entity_id = ?1",
                    "DELETE FROM ai_semantics WHERE entity_id = ?1",
                    "DELETE FROM entity_versions WHERE entity_id = ?1",
                    "DELETE FROM ingest_clues WHERE entity_id = ?1",
                    "DELETE FROM tree_entries WHERE entity_id = ?1",
                ] {
                    tx.execute(sql, params![entity.id])?;
                }
                let rel = "DELETE FROM entity_relations WHERE parent_id = ?1 OR child_id = ?1";
                tx.execute(rel, params![entity.id])?;
                tx.execute("DELETE FROM entities WHERE id = ?1", params![entity.id])?;
                pruned += 1;
            }
            Ok(OrphanGcReport {
                total_orphans: total,
                eligible_orphans: eligible.len(),
                pruned_entities: pruned,
            })
        })
    }

    pub fn upsert_ai_semantic(&self, input: &AiSemanticInput) -> Result<AiSemanticRecord> {
        let at = Utc::now();
        let conn = self.lock()?;
        if !entity_exists_conn(&conn, &input.entity_id)? {
            bail!("not found: entity {}", input.entity_id);
        }
        conn.execute(
            "INSERT INTO ai_semantics (entity_id, description, tags_json, status, model, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6) \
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
        query_opt(
            &conn,
            "SELECT entity_id, description, tags_json, status, model, updated_at FROM ai_semantics WHERE entity_id = ?1",
            [entity_id],
            select_semantic,
        )?
        .map(ai_from_raw)
        .transpose()
    }

    pub fn list_ai_semantics(&self) -> Result<Vec<AiSemanticRecord>> {
        self.list_ai_semantics_opt(None)
    }

    pub fn list_ai_semantics_by_status(
        &self,
        status: AiSemanticStatus,
    ) -> Result<Vec<AiSemanticRecord>> {
        self.list_ai_semantics_opt(Some(status))
    }

    fn list_ai_semantics_opt(
        &self,
        status: Option<AiSemanticStatus>,
    ) -> Result<Vec<AiSemanticRecord>> {
        let conn = self.lock()?;
        query_all(
            &conn,
            "SELECT entity_id, description, tags_json, status, model, updated_at FROM ai_semantics WHERE (?1 IS NULL OR status = ?1) ORDER BY entity_id",
            [status.map(AiSemanticStatus::as_str)],
            select_semantic,
        )?
        .into_iter()
        .map(ai_from_raw)
        .collect()
    }

    pub fn list_ai_pending(&self) -> Result<Vec<AiSemanticRecord>> {
        self.list_ai_semantics_by_status(AiSemanticStatus::Pending)
    }

    pub fn delete_ai_semantic(&self, entity_id: &str) -> Result<bool> {
        let conn = self.lock()?;
        Ok(conn.execute("DELETE FROM ai_semantics WHERE entity_id = ?1", [entity_id])? > 0)
    }

    pub fn search_semantics(
        &self,
        query: &str,
        limit: Option<usize>,
    ) -> Result<SemanticSearchResult> {
        let effective = clamp_search_limit(limit);
        let match_q: String = query
            .split_whitespace()
            .map(|t| format!("\"{}\"", t.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(" ");
        if match_q.is_empty() {
            return Ok(SemanticSearchResult {
                limit: effective,
                results: Vec::new(),
            });
        }
        let conn = self.lock()?;
        let rows = query_all(
            &conn,
            "SELECT s.entity_id, s.description, s.tags_json, s.status, s.model, s.updated_at \
             FROM ai_semantics_fts JOIN ai_semantics s ON s.entity_id = ai_semantics_fts.entity_id \
             WHERE ai_semantics_fts MATCH ?1 ORDER BY rank LIMIT ?2",
            params![match_q, effective as i64],
            select_semantic,
        )?;
        let results = rows
            .into_iter()
            .map(|r| {
                let s = ai_from_raw(r)?;
                Ok(SemanticSearchHit {
                    entity_id: s.entity_id,
                    description: s.description,
                    tags_json: s.tags_json,
                    status: s.status,
                    model: s.model,
                    updated_at: s.updated_at,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(SemanticSearchResult {
            limit: effective,
            results,
        })
    }
}

type RawSemantic = (
    String,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    String,
);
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
