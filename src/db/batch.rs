//! Entity creation and ingest batch persistence helpers.
use anyhow::{bail, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection};

use super::entities::upsert_mirror_state_conn;
use super::trees::resolve_tree_id_conn;
use super::*;
use crate::model::{
    generate_ulid, new_entity_id, validate_virtual_path, BlobHash, EntityKind, EntityRecord,
    IngestBatchItem, IngestItemOutcome, MirrorStateInput, NewEntityInput,
};

fn insert_entity_row(
    conn: &Connection,
    id: &str,
    kind: EntityKind,
    blob_hash: Option<&BlobHash>,
    canonical: &str,
    ts: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at) VALUES (?1, ?2, ?3, ?4, ?5, ?5)",
        params![id, kind.as_str(), blob_hash.map(BlobHash::as_str), canonical, ts],
    )?;
    if kind == EntityKind::File {
        if let Some(hash) = blob_hash {
            conn.execute(
                "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at) VALUES (?1, 1, ?2, ?3)",
                params![id, hash.as_str(), ts],
            )?;
        }
    }
    Ok(())
}
pub(super) fn create_entity_conn(
    conn: &Connection,
    input: &NewEntityInput,
    at: DateTime<Utc>,
) -> Result<EntityRecord> {
    let id = match &input.id {
        Some(id) if !id.trim().is_empty() => id.clone(),
        Some(_) => bail!("invalid database data: entity id must not be empty"),
        None => new_entity_id(),
    };
    validate_kind_blob_rule(input.kind, input.blob_hash.as_ref())?;
    let (meta, canonical) = validate_meta_json(&input.meta_json, input.kind)?;
    if let Some(hash) = &input.blob_hash {
        if get_raw_blob_conn(conn, hash)?.is_none() {
            bail!("not found: blob {hash}");
        }
    }
    let ts = format_utc(at);
    insert_entity_row(
        conn,
        &id,
        input.kind,
        input.blob_hash.as_ref(),
        &canonical,
        &ts,
    )?;
    Ok(EntityRecord {
        id,
        kind: input.kind,
        blob_hash: input.blob_hash.clone(),
        meta,
        meta_json: canonical,
        created_at: at,
        updated_at: at,
    })
}
pub(super) fn ingest_item_conn(
    conn: &Connection,
    item: &IngestBatchItem,
    at: DateTime<Utc>,
) -> Result<IngestItemOutcome> {
    validate_virtual_path(&item.virtual_path)?;
    let tree_id = resolve_tree_id_conn(conn, &item.tree_name)?
        .ok_or_else(|| anyhow::anyhow!("not found: tree {}", item.tree_name))?;
    let is_file = item.kind == EntityKind::File;
    if is_file && (item.blob_hash.is_none() || item.blob_size.is_none()) {
        bail!("invalid database data: file ingest item requires blob_hash and blob_size");
    }
    if !is_file && (item.blob_hash.is_some() || item.blob_size.is_some()) {
        bail!("invalid database data: non-file ingest item must not carry blob data");
    }
    let (meta, canonical) = validate_meta_json(&item.meta_json, item.kind)?;
    validate_kind_blob_rule(item.kind, item.blob_hash.as_ref())?;
    let blob_state = match (&item.blob_hash, item.blob_size) {
        (Some(hash), Some(size)) => Some(ensure_blob_conn(conn, hash, size, at)?),
        _ => None,
    };
    let existing_id: Option<String> = query_opt(
        conn,
        "SELECT entity_id FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2",
        params![tree_id, item.virtual_path],
        |r| r.get::<_, Option<String>>(0),
    )?
    .flatten();
    let existing = match existing_id.as_deref() {
        Some(id) => get_entity_conn(conn, id)?,
        None => None,
    };
    let ts = format_utc(at);
    let (entity_id, version, created) = match existing {
        Some(entity) if entity.kind == item.kind => match item.kind {
            EntityKind::File => {
                let hash = item.blob_hash.as_ref().expect("validated");
                let next: i64 = conn.query_row(
                    "SELECT COALESCE(MAX(version), 0) + 1 FROM entity_versions WHERE entity_id = ?1",
                    params![entity.id],
                    |r| r.get(0),
                )?;
                conn.execute(
                    "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![entity.id, next, hash.as_str(), ts],
                )?;
                conn.execute(
                    "UPDATE entities SET blob_hash = ?1, meta_json = ?2, updated_at = ?3 WHERE id = ?4",
                    params![hash.as_str(), canonical, ts, entity.id],
                )?;
                (entity.id, Some(next), false)
            }
            _ => {
                conn.execute(
                    "UPDATE entities SET meta_json = ?1, updated_at = ?2 WHERE id = ?3",
                    params![canonical, ts, entity.id],
                )?;
                (entity.id, None, false)
            }
        },
        _ => {
            let id = new_entity_id();
            insert_entity_row(
                conn,
                &id,
                item.kind,
                item.blob_hash.as_ref(),
                &canonical,
                &ts,
            )?;
            let version = (item.kind == EntityKind::File).then_some(1);
            (id, version, true)
        }
    };
    conn.execute(
        "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at) VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(tree_id, virtual_path) DO UPDATE SET entity_id = excluded.entity_id, updated_at = excluded.updated_at",
        params![tree_id, item.virtual_path, entity_id, ts],
    )?;
    if let Some(old_id) = existing_id {
        if old_id != entity_id {
            touch_entity_updated_at_conn(conn, &old_id, at)?;
        }
    }
    let mut mirror_updated = false;
    if let (Some(source_id), Some(hash), Some(size)) =
        (&item.source_id, &item.blob_hash, item.blob_size)
    {
        let rel = item
            .rel_path
            .as_deref()
            .filter(|p| !p.is_empty())
            .unwrap_or(&item.virtual_path);
        let mtime = match &item.clue {
            Some(clue) => clue.mtime,
            None => parse_utc(&meta.mtime, "entities.meta_json.mtime")?,
        };
        upsert_mirror_state_conn(
            conn,
            &MirrorStateInput {
                source_id: source_id.clone(),
                rel_path: rel.to_string(),
                size,
                mtime,
                blob_hash: hash.clone(),
            },
            at,
        )?;
        mirror_updated = true;
    }
    let clue_id = match &item.clue {
        Some(clue) => {
            let id = generate_ulid();
            conn.execute(
                "INSERT INTO ingest_clues (id, entity_id, source_host, orig_path, mtime, ingested_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    id,
                    entity_id,
                    clue.source_host,
                    clue.orig_path,
                    format_utc(clue.mtime),
                    ts
                ],
            )?;
            Some(id)
        }
        None => None,
    };
    Ok(IngestItemOutcome {
        virtual_path: item.virtual_path.clone(),
        entity_id,
        entity_created: created,
        version,
        blob_created: blob_state.as_ref().is_some_and(|(_, created)| *created),
        clue_id,
        mirror_updated,
    })
}
