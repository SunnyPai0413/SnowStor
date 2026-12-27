//! Trees, tree entries, joined tree projection queries, and cycle-checked entity relations.
use anyhow::{anyhow, bail, Result};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};

use super::*;
use crate::model::{
    validate_tree_name, validate_virtual_path, EntityRelationRecord, ResolvedTreeEntry,
    TreeEntryRecord, TreeRecord,
};

type RawTree = (i64, String, String);
type RawEntry = (i64, String, Option<String>, String);
type RawRel = (String, String, String);

fn tree_from_raw((id, name, created_at): RawTree) -> Result<TreeRecord> {
    Ok(TreeRecord {
        id,
        name,
        created_at: parse_utc(&created_at, "trees.created_at")?,
    })
}

fn entry_from_raw(
    (tree_id, virtual_path, entity_id, updated_at): RawEntry,
) -> Result<TreeEntryRecord> {
    Ok(TreeEntryRecord {
        tree_id,
        virtual_path,
        entity_id,
        updated_at: parse_utc(&updated_at, "tree_entries.updated_at")?,
    })
}

fn select_tree_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawTree> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

fn select_entry_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawEntry> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
}

fn select_rel_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawRel> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

pub(super) fn get_tree_by_name_conn(conn: &Connection, name: &str) -> Result<Option<TreeRecord>> {
    let raw: Option<RawTree> = conn
        .query_row(
            "SELECT id, name, created_at FROM trees WHERE name = ?1",
            params![name],
            select_tree_row,
        )
        .optional()?;
    raw.map(tree_from_raw).transpose()
}

pub(super) fn list_trees_conn(conn: &Connection) -> Result<Vec<TreeRecord>> {
    let mut stmt = conn.prepare("SELECT id, name, created_at FROM trees ORDER BY name")?;
    let rows = stmt.query_map([], select_tree_row)?;
    collect_rows(rows)?.into_iter().map(tree_from_raw).collect()
}

pub(super) fn create_tree_conn(
    conn: &Connection,
    name: &str,
    at: chrono::DateTime<Utc>,
) -> Result<TreeRecord> {
    validate_tree_name(name)?;
    if get_tree_by_name_conn(conn, name)?.is_some() {
        bail!("invalid database data: tree already exists: {name}");
    }
    conn.execute(
        "INSERT INTO trees (name, created_at) VALUES (?1, ?2)",
        params![name, format_utc(at)],
    )?;
    Ok(TreeRecord {
        id: conn.last_insert_rowid(),
        name: name.to_string(),
        created_at: at,
    })
}

pub(super) fn resolve_tree_id_conn(conn: &Connection, name: &str) -> Result<Option<i64>> {
    Ok(conn
        .query_row(
            "SELECT id FROM trees WHERE name = ?1",
            params![name],
            |row| row.get(0),
        )
        .optional()?)
}

pub(super) fn list_tree_entries_conn(
    conn: &Connection,
    tree_name: &str,
) -> Result<Vec<TreeEntryRecord>> {
    let tree_id = resolve_tree_id_conn(conn, tree_name)?
        .ok_or_else(|| anyhow!("not found: tree {tree_name}"))?;
    let mut stmt = conn.prepare(
        "SELECT tree_id, virtual_path, entity_id, updated_at
         FROM tree_entries
         WHERE tree_id = ?1
         ORDER BY virtual_path",
    )?;
    let rows = stmt.query_map(params![tree_id], select_entry_row)?;
    collect_rows(rows)?
        .into_iter()
        .map(entry_from_raw)
        .collect()
}

fn list_relations_conn(
    conn: &Connection,
    entity_id: Option<&str>,
) -> Result<Vec<EntityRelationRecord>> {
    let mut stmt = conn.prepare(
        "SELECT parent_id, child_id, rel_name
         FROM entity_relations
         WHERE (?1 IS NULL OR parent_id = ?1 OR child_id = ?1)
         ORDER BY parent_id, child_id",
    )?;
    let rows = stmt.query_map(params![entity_id], select_rel_row)?;
    let mut out = Vec::new();
    for (parent_id, child_id, rel_name) in collect_rows(rows)? {
        out.push(EntityRelationRecord {
            parent_id,
            child_id,
            rel_name,
        });
    }
    Ok(out)
}

impl MetaDb {
    pub fn create_tree(&self, name: &str) -> Result<TreeRecord> {
        let now = Utc::now();
        self.with_tx(|tx| create_tree_conn(tx, name, now))
    }

    pub fn ensure_tree(&self, name: &str) -> Result<TreeRecord> {
        let now = Utc::now();
        self.with_tx(|tx| match get_tree_by_name_conn(tx, name)? {
            Some(existing) => Ok(existing),
            None => create_tree_conn(tx, name, now),
        })
    }

    pub fn get_tree_by_name(&self, name: &str) -> Result<Option<TreeRecord>> {
        let conn = self.lock()?;
        get_tree_by_name_conn(&conn, name)
    }

    pub fn list_trees(&self) -> Result<Vec<TreeRecord>> {
        let conn = self.lock()?;
        list_trees_conn(&conn)
    }

    pub fn set_tree_entry(
        &self,
        tree_name: &str,
        virtual_path: &str,
        entity_id: Option<&str>,
    ) -> Result<TreeEntryRecord> {
        validate_virtual_path(virtual_path)?;
        let now = Utc::now();
        self.with_tx(|tx| {
            let tree_id = resolve_tree_id_conn(tx, tree_name)?
                .ok_or_else(|| anyhow!("not found: tree {tree_name}"))?;
            if let Some(id) = entity_id {
                if !entity_exists_conn(tx, id)? {
                    bail!("not found: entity {id}");
                }
            }
            let previous_entity_id: Option<String> = query_opt(
                tx,
                "SELECT entity_id FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2",
                params![tree_id, virtual_path],
                |row| row.get::<_, Option<String>>(0),
            )?
            .flatten();
            tx.execute(
                "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(tree_id, virtual_path) DO UPDATE SET
                     entity_id = excluded.entity_id,
                     updated_at = excluded.updated_at",
                params![tree_id, virtual_path, entity_id, format_utc(now)],
            )?;
            if let Some(old_id) = previous_entity_id {
                if Some(old_id.as_str()) != entity_id {
                    touch_entity_updated_at_conn(tx, &old_id, now)?;
                }
            }
            Ok(TreeEntryRecord {
                tree_id,
                virtual_path: virtual_path.to_string(),
                entity_id: entity_id.map(str::to_string),
                updated_at: now,
            })
        })
    }

    pub fn remove_tree_entry(&self, tree_name: &str, virtual_path: &str) -> Result<bool> {
        validate_virtual_path(virtual_path)?;
        let now = Utc::now();
        self.with_tx(|tx| {
            let Some(tree_id) = resolve_tree_id_conn(tx, tree_name)? else {
                return Ok(false);
            };
            let detached_entity_id: Option<String> = query_opt(
                tx,
                "SELECT entity_id FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2",
                params![tree_id, virtual_path],
                |row| row.get::<_, Option<String>>(0),
            )?
            .flatten();
            let deleted = tx.execute(
                "DELETE FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2",
                params![tree_id, virtual_path],
            )?;
            if deleted > 0 {
                if let Some(old_id) = detached_entity_id {
                    touch_entity_updated_at_conn(tx, &old_id, now)?;
                }
            }
            Ok(deleted > 0)
        })
    }

    pub fn get_tree_entry(
        &self,
        tree_name: &str,
        virtual_path: &str,
    ) -> Result<Option<TreeEntryRecord>> {
        validate_virtual_path(virtual_path)?;
        let conn = self.lock()?;
        let Some(tree_id) = resolve_tree_id_conn(&conn, tree_name)? else {
            return Ok(None);
        };
        let raw: Option<RawEntry> = conn
            .query_row(
                "SELECT tree_id, virtual_path, entity_id, updated_at
                 FROM tree_entries
                 WHERE tree_id = ?1 AND virtual_path = ?2",
                params![tree_id, virtual_path],
                select_entry_row,
            )
            .optional()?;
        raw.map(entry_from_raw).transpose()
    }

    pub fn list_tree_entries(&self, tree_name: &str) -> Result<Vec<TreeEntryRecord>> {
        let conn = self.lock()?;
        list_tree_entries_conn(&conn, tree_name)
    }

    pub fn list_tree_entries_with_prefix(
        &self,
        tree_name: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<TreeEntryRecord>> {
        let prefix = match prefix {
            Some(value) if !value.is_empty() => {
                validate_virtual_path(value)?;
                Some(value.to_string())
            }
            _ => None,
        };
        let entries = self.list_tree_entries(tree_name)?;
        Ok(match prefix {
            None => entries,
            Some(prefix) => {
                let with_slash = format!("{prefix}/");
                entries
                    .into_iter()
                    .filter(|entry| {
                        entry.virtual_path == prefix || entry.virtual_path.starts_with(&with_slash)
                    })
                    .collect()
            }
        })
    }

    /// Fetch tree entries joined with their `entities` rows in a single SQL query
    /// (avoiding N+1 lookups during `materialize`, `export`, and `tree ls`).
    pub fn list_resolved_tree_entries(
        &self,
        tree_name: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<ResolvedTreeEntry>> {
        let normalized_prefix = match prefix {
            Some(value) if !value.is_empty() => {
                validate_virtual_path(value)?;
                Some(value)
            }
            _ => None,
        };
        let conn = self.lock()?;
        let tree_id = resolve_tree_id_conn(&conn, tree_name)?
            .ok_or_else(|| anyhow!("not found: tree {tree_name}"))?;

        type RawJoined = (
            i64,
            String,
            Option<String>,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        );

        let mapper = |row: &rusqlite::Row<'_>| -> rusqlite::Result<RawJoined> {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
                row.get(5)?,
                row.get(6)?,
                row.get(7)?,
                row.get(8)?,
                row.get(9)?,
            ))
        };

        let raw_rows: Vec<RawJoined> = match normalized_prefix {
            None => query_all(
                &conn,
                "SELECT
                     te.tree_id, te.virtual_path, te.entity_id, te.updated_at,
                     e.id, e.kind, e.blob_hash, e.meta_json, e.created_at, e.updated_at
                 FROM tree_entries te
                 LEFT JOIN entities e ON e.id = te.entity_id
                 WHERE te.tree_id = ?1
                 ORDER BY te.virtual_path",
                params![tree_id],
                mapper,
            )?,
            Some(prefix_str) => {
                // ASCII '/' (0x2F) is immediately followed by '0' (0x30), so
                // `virtual_path >= '{prefix}/' AND virtual_path < '{prefix}0'`
                // matches exact descendants while utilizing the PK B-tree index.
                let lower = format!("{prefix_str}/");
                let upper = format!("{prefix_str}0");
                query_all(
                    &conn,
                    "SELECT
                         te.tree_id, te.virtual_path, te.entity_id, te.updated_at,
                         e.id, e.kind, e.blob_hash, e.meta_json, e.created_at, e.updated_at
                     FROM tree_entries te
                     LEFT JOIN entities e ON e.id = te.entity_id
                     WHERE te.tree_id = ?1
                       AND (te.virtual_path = ?2 OR (te.virtual_path >= ?3 AND te.virtual_path < ?4))
                     ORDER BY te.virtual_path",
                    params![tree_id, prefix_str, lower, upper],
                    mapper,
                )?
            }
        };

        let mut resolved = Vec::with_capacity(raw_rows.len());
        for (
            row_tree_id,
            virtual_path,
            entry_entity_id,
            entry_updated_at,
            entity_id,
            entity_kind,
            entity_blob_hash,
            entity_meta_json,
            entity_created_at,
            entity_updated_at,
        ) in raw_rows
        {
            let entity = match entry_entity_id {
                None => None,
                Some(expected_id) => {
                    let Some(id) = entity_id else {
                        bail!(
                            "missing entity {expected_id} referenced by tree entry {virtual_path}"
                        );
                    };
                    let kind = entity_kind
                        .ok_or_else(|| anyhow!("missing kind for entity {expected_id}"))?;
                    let meta_json = entity_meta_json
                        .ok_or_else(|| anyhow!("missing meta_json for entity {expected_id}"))?;
                    let created_at = entity_created_at
                        .ok_or_else(|| anyhow!("missing created_at for entity {expected_id}"))?;
                    let updated_at = entity_updated_at
                        .ok_or_else(|| anyhow!("missing updated_at for entity {expected_id}"))?;
                    Some(entity_from_raw((
                        id,
                        kind,
                        entity_blob_hash,
                        meta_json,
                        created_at,
                        updated_at,
                    ))?)
                }
            };
            resolved.push(ResolvedTreeEntry {
                tree_id: row_tree_id,
                virtual_path,
                entity,
                updated_at: parse_utc(&entry_updated_at, "tree_entries.updated_at")?,
            });
        }
        Ok(resolved)
    }

    pub fn add_entity_relation(
        &self,
        parent_id: &str,
        child_id: &str,
        rel_name: &str,
    ) -> Result<EntityRelationRecord> {
        self.with_tx(|tx| {
            if !entity_exists_conn(tx, parent_id)? {
                bail!("not found: entity {parent_id}");
            }
            if !entity_exists_conn(tx, child_id)? {
                bail!("not found: entity {child_id}");
            }
            if parent_id == child_id {
                bail!("entity relation cycle detected: {parent_id} -> {child_id}");
            }
            let reaches: i64 = tx.query_row(
                "WITH RECURSIVE reachable(id) AS (
                     SELECT ?1
                     UNION
                     SELECT r.child_id
                     FROM entity_relations r
                     JOIN reachable ON r.parent_id = reachable.id
                 )
                 SELECT EXISTS(SELECT 1 FROM reachable WHERE id = ?2)",
                params![child_id, parent_id],
                |row| row.get(0),
            )?;
            if reaches != 0 {
                bail!("entity relation cycle detected: {parent_id} -> {child_id}");
            }
            tx.execute(
                "INSERT INTO entity_relations (parent_id, child_id, rel_name)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(parent_id, child_id) DO UPDATE SET rel_name = excluded.rel_name",
                params![parent_id, child_id, rel_name],
            )?;
            Ok(EntityRelationRecord {
                parent_id: parent_id.to_string(),
                child_id: child_id.to_string(),
                rel_name: rel_name.to_string(),
            })
        })
    }

    pub fn remove_entity_relation(&self, parent_id: &str, child_id: &str) -> Result<bool> {
        let now = Utc::now();
        self.with_tx(|tx| {
            let deleted = tx.execute(
                "DELETE FROM entity_relations WHERE parent_id = ?1 AND child_id = ?2",
                params![parent_id, child_id],
            )?;
            if deleted > 0 {
                touch_entity_updated_at_conn(tx, parent_id, now)?;
                touch_entity_updated_at_conn(tx, child_id, now)?;
            }
            Ok(deleted > 0)
        })
    }

    pub fn list_entity_relations(&self, entity_id: &str) -> Result<Vec<EntityRelationRecord>> {
        let conn = self.lock()?;
        list_relations_conn(&conn, Some(entity_id))
    }

    pub fn list_all_entity_relations(&self) -> Result<Vec<EntityRelationRecord>> {
        let conn = self.lock()?;
        list_relations_conn(&conn, None)
    }
}
