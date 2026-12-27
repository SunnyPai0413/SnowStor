//! Blobs, entities, ingestion batches, mirror state, and orphan GC.
use std::collections::BTreeSet;

use anyhow::{bail, Result};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, Row};

use super::batch::{create_entity_conn, ingest_item_conn};
use super::vec::vec0_delete_conn;
use super::*;
use crate::model::{
    BlobRecord, EntityKind, EntityRecord, EntityVersionRecord, IngestBatchItem, IngestBatchResult,
    IngestClueRecord, MirrorStateInput, MirrorStateRecord, NewEntityInput, OrphanGcReport,
    VecBackend,
};

type RawBlob = (String, i64, String, String);
type RawClue = (String, String, String, String, String, String);
type RawMirror = (String, String, i64, String, String, String);

fn select_clue(row: &Row<'_>) -> rusqlite::Result<RawClue> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
    ))
}

fn select_mirror(row: &Row<'_>) -> rusqlite::Result<RawMirror> {
    Ok((
        row.get(0)?,
        row.get(1)?,
        row.get(2)?,
        row.get(3)?,
        row.get(4)?,
        row.get(5)?,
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

pub(super) fn get_mirror_state_conn(
    conn: &Connection,
    source_id: &str,
    rel_path: &str,
) -> Result<Option<MirrorStateRecord>> {
    let raw = query_opt(
        conn,
        "SELECT source_id, rel_path, size, mtime, blob_hash, updated_at
         FROM mirror_state
         WHERE source_id = ?1 AND rel_path = ?2",
        params![source_id, rel_path],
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
        "INSERT INTO mirror_state (source_id, rel_path, size, mtime, blob_hash, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(source_id, rel_path) DO UPDATE SET
             size = excluded.size,
             mtime = excluded.mtime,
             blob_hash = excluded.blob_hash,
             updated_at = excluded.updated_at",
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
         UNION
         SELECT blob_hash FROM entity_versions WHERE blob_hash IS NOT NULL
         ORDER BY blob_hash",
        [],
        |row| row.get::<_, String>(0),
    )?;
    rows.into_iter()
        .map(|hash| parse_blob_hash_str(&hash, "active blob hash"))
        .collect()
}

fn orphan_entities_conn(conn: &Connection) -> Result<Vec<EntityRecord>> {
    let raw = query_all(
        conn,
        "SELECT e.id, e.kind, e.blob_hash, e.meta_json, e.created_at, e.updated_at
         FROM entities e
         WHERE NOT EXISTS (SELECT 1 FROM tree_entries t WHERE t.entity_id = e.id)
           AND NOT EXISTS (
               SELECT 1 FROM entity_relations r
               WHERE r.parent_id = e.id OR r.child_id = e.id
           )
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

    pub fn active_blob_hashes(&self) -> Result<BTreeSet<BlobHash>> {
        active_blob_hashes_conn(&*self.lock()?)
    }

    pub fn list_inactive_blob_hashes(&self) -> Result<Vec<BlobHash>> {
        let conn = self.lock()?;
        let active = active_blob_hashes_conn(&conn)?;
        let rows = query_all(&conn, "SELECT hash FROM blobs ORDER BY hash", [], |row| {
            row.get::<_, String>(0)
        })?;
        let mut inactive = Vec::new();
        for raw_hash in rows {
            let hash = parse_blob_hash_str(&raw_hash, "blobs.hash")?;
            if !active.contains(&hash) {
                inactive.push(hash);
            }
        }
        Ok(inactive)
    }

    /// Delete inactive blob rows and any `mirror_state` entries referencing them.
    /// Re-verifies active references inside the write transaction so concurrently
    /// ingested blobs are never removed from SQLite.
    pub fn delete_inactive_blobs(&self, hashes: &[BlobHash]) -> Result<usize> {
        if hashes.is_empty() {
            return Ok(0);
        }
        self.with_tx(|tx| {
            let active = active_blob_hashes_conn(tx)?;
            let mut deleted_blobs = 0usize;
            for hash in hashes {
                if active.contains(hash) {
                    continue;
                }
                let hash_str = hash.as_str();
                tx.execute(
                    "DELETE FROM mirror_state WHERE blob_hash = ?1",
                    params![hash_str],
                )?;
                deleted_blobs +=
                    tx.execute("DELETE FROM blobs WHERE hash = ?1", params![hash_str])?;
            }
            Ok(deleted_blobs)
        })
    }

    pub fn create_entity(&self, input: NewEntityInput) -> Result<EntityRecord> {
        let now = Utc::now();
        self.with_tx(|tx| create_entity_conn(tx, &input, now))
    }

    pub fn get_entity(&self, id: &str) -> Result<Option<EntityRecord>> {
        get_entity_conn(&*self.lock()?, id)
    }

    pub fn list_entities(&self) -> Result<Vec<EntityRecord>> {
        let raw = query_all(
            &*self.lock()?,
            "SELECT id, kind, blob_hash, meta_json, created_at, updated_at
             FROM entities
             ORDER BY id",
            [],
            select_entity,
        )?;
        raw.into_iter().map(entity_from_raw).collect()
    }

    pub fn update_entity_meta(&self, id: &str, meta_json: &str) -> Result<EntityRecord> {
        let timestamp = format_utc(Utc::now());
        self.with_tx(|tx| {
            let existing = get_entity_conn(tx, id)?
                .ok_or_else(|| anyhow::anyhow!("not found: entity {id}"))?;
            let (_, canonical) = validate_meta_json(meta_json, existing.kind)?;
            tx.execute(
                "UPDATE entities SET meta_json = ?1, updated_at = ?2 WHERE id = ?3",
                params![canonical, timestamp, id],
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
        let now = Utc::now();
        let timestamp = format_utc(now);
        self.with_tx(|tx| {
            let existing = get_entity_conn(tx, id)?
                .ok_or_else(|| anyhow::anyhow!("not found: entity {id}"))?;
            if existing.kind != EntityKind::File {
                bail!("invalid database data: entity {id} is not a file entity");
            }
            let (_, canonical) = validate_meta_json(meta_json, EntityKind::File)?;
            ensure_blob_conn(tx, hash, size, now)?;
            let next_version: i64 = tx.query_row(
                "SELECT COALESCE(MAX(version), 0) + 1 FROM entity_versions WHERE entity_id = ?1",
                params![id],
                |row| row.get(0),
            )?;
            let hash_str = hash.as_str();
            tx.execute(
                "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![id, next_version, hash_str, timestamp],
            )?;
            tx.execute(
                "UPDATE entities SET blob_hash = ?1, meta_json = ?2, updated_at = ?3 WHERE id = ?4",
                params![hash_str, canonical, timestamp, id],
            )?;
            tx.execute(
                "UPDATE tree_entries SET updated_at = ?1 WHERE entity_id = ?2",
                params![timestamp, id],
            )?;
            Ok(EntityVersionRecord {
                entity_id: id.to_string(),
                version: next_version,
                blob_hash: hash.clone(),
                created_at: now,
            })
        })
    }

    pub fn list_entity_versions(&self, id: &str) -> Result<Vec<EntityVersionRecord>> {
        let conn = self.lock()?;
        let raw = query_all(
            &conn,
            "SELECT entity_id, version, blob_hash, created_at
             FROM entity_versions
             WHERE entity_id = ?1
             ORDER BY version",
            params![id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )?;
        raw.into_iter().map(version_from_raw).collect()
    }

    pub fn list_ingest_clues(&self) -> Result<Vec<IngestClueRecord>> {
        let raw = query_all(
            &*self.lock()?,
            "SELECT id, entity_id, source_host, orig_path, mtime, ingested_at
             FROM ingest_clues
             ORDER BY ingested_at, id",
            [],
            select_clue,
        )?;
        raw.into_iter().map(clue_from_raw).collect()
    }

    pub fn get_mirror_state(
        &self,
        source_id: &str,
        rel_path: &str,
    ) -> Result<Option<MirrorStateRecord>> {
        get_mirror_state_conn(&*self.lock()?, source_id, rel_path)
    }

    pub fn is_mirror_unchanged(
        &self,
        source_id: &str,
        rel_path: &str,
        size: u64,
        mtime: DateTime<Utc>,
    ) -> Result<bool> {
        Ok(self
            .get_mirror_state(source_id, rel_path)?
            .is_some_and(|record| record.size == size && record.mtime == mtime))
    }

    pub fn ingest_batch(&self, items: &[IngestBatchItem]) -> Result<IngestBatchResult> {
        let now = Utc::now();
        self.with_tx(|tx| {
            let mut result = IngestBatchResult::default();
            for item in items {
                let outcome = ingest_item_conn(tx, item, now)?;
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

    /// Evaluate and optionally prune orphan entities whose `updated_at`
    /// (refreshed whenever an entity is detached from a tree or relation) is
    /// strictly older than `now - grace`.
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
            let eligible = orphans
                .iter()
                .filter(|entity| entity.updated_at < cutoff)
                .count();
            return Ok(OrphanGcReport {
                total_orphans: orphans.len(),
                eligible_orphans: eligible,
                pruned_entities: 0,
            });
        }
        self.with_tx(|tx| {
            let backend = self.vec_backend;
            let orphans = orphan_entities_conn(tx)?;
            let total_orphans = orphans.len();
            let eligible: Vec<EntityRecord> = orphans
                .into_iter()
                .filter(|entity| entity.updated_at < cutoff)
                .collect();
            let mut pruned_entities = 0usize;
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
                tx.execute(
                    "DELETE FROM entity_relations WHERE parent_id = ?1 OR child_id = ?1",
                    params![entity.id],
                )?;
                tx.execute("DELETE FROM entities WHERE id = ?1", params![entity.id])?;
                pruned_entities += 1;
            }
            Ok(OrphanGcReport {
                total_orphans,
                eligible_orphans: eligible.len(),
                pruned_entities,
            })
        })
    }
}
