//! 目录树、树挂载拓扑校验、共享投影/导出蓝图 `TreePlan` 与实体关系 DAG 判环。
//! - 管什么：管理多棵虚拟目录树和实体父子关系，并统一用单次 `LEFT JOIN` 产出给 `materialize` 和 `export` 共用的 `TreePlan`。
//! - 会改哪里：只读写 SQLite 的 `trees`/`tree_entries`/`entity_relations` 表（摘除引用时顺带刷新 `entities.detached_at`）。
//! - 绝不会碰什么：不直接碰硬盘；写库和读库双向拦住非法树名、悬空外键和“文件/软链下面挂子节点”的坏拓扑。
use std::collections::{btree_map::Entry, BTreeMap};

use anyhow::{anyhow, bail, Result};
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};

use super::{
    decode_entity_row, entity_exists_conn, format_ts, next_sync_seq_tx, now_rfc3339, parse_ts,
    query_all, touch_entity_detached_tx, MetaDb,
};
use crate::model::{
    validate_tree_name, validate_virtual_path, BlobHash, EntityKind, EntityMeta, EntityRecord,
    EntityRelationRecord, ResolvedTreeEntry, TreeEntryRecord, TreeRecord,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TreeItem {
    Dir,
    EmptyDir,
    File { hash: BlobHash, meta: EntityMeta },
    Symlink(String),
}

#[derive(Debug, Clone)]
pub struct TreePlan {
    pub tree_name: String,
    pub entries: BTreeMap<String, TreeItem>,
}

type RawTree = (i64, String, String);
type RawJoined = (i64, String, Option<String>, String, Option<EntityRecord>);

fn select_tree(row: &Row<'_>) -> rusqlite::Result<RawTree> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
}

fn parse_tree((id, name, created_at): RawTree) -> Result<TreeRecord> {
    validate_tree_name(&name)?;
    Ok(TreeRecord {
        id,
        name,
        created_at: parse_ts(&created_at)?,
    })
}

fn select_joined(row: &Row<'_>) -> rusqlite::Result<RawJoined> {
    let entity = match row.get::<_, Option<String>>(4)? {
        Some(_) => Some(decode_entity_row(row, 4)?),
        None => None,
    };
    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, entity))
}

pub(super) fn find_tree_id(conn: &Connection, name: &str) -> Result<Option<i64>> {
    Ok(conn
        .query_row("SELECT id FROM trees WHERE name = ?1", params![name], |r| {
            r.get(0)
        })
        .optional()?)
}

fn tree_id_or_err(conn: &Connection, name: &str) -> Result<i64> {
    validate_tree_name(name)?;
    find_tree_id(conn, name)?.ok_or_else(|| anyhow!("not found: tree {name}"))
}

fn entry_entity_conn(
    conn: &Connection,
    tree_id: i64,
    virtual_path: &str,
) -> Result<Option<Option<String>>> {
    let sql = "SELECT entity_id FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2";
    Ok(conn
        .query_row(sql, params![tree_id, virtual_path], |r| r.get(0))
        .optional()?)
}

pub(super) fn strict_ancestors(path: &str) -> impl Iterator<Item = &str> + '_ {
    path.match_indices('/').map(move |(i, _)| &path[..i])
}

fn has_child(entries: &BTreeMap<String, TreeItem>, path: &str) -> bool {
    let prefix = format!("{path}/");
    entries
        .range(prefix.clone()..)
        .next()
        .is_some_and(|(k, _)| k.starts_with(&prefix))
}

pub(crate) fn resolve_tree_id_tx(tx: &Transaction<'_>, tree_name: &str) -> Result<i64> {
    tree_id_or_err(tx, tree_name)
}

/// 事务内挂载/覆盖单个树条目的核心入口（写库拓扑门禁）：
/// 1. 校验虚拟路径，并逐级检查所有严格祖先：只要任一祖先已是文件或软链（非目录），直接拒绝。
/// 2. 若当前挂载的是文件或软链，用 `path/`..`path0` 索引范围查是否已有子条目，有则直接拒绝。
/// 3. 若原地原本挂着另一个旧实体，刷新旧实体的 `detached_at`（让孤儿宽限期从此刻起算），再写入新挂载。
///
/// 中途报错或断电状态：运行在调用方写事务内，报错自动回滚，绝不往库里放进无法合法投影或导出的坏树结构。
pub(crate) fn set_tree_entry_tx(
    tx: &Transaction<'_>,
    tree_id: i64,
    virtual_path: &str,
    entity_id: Option<&str>,
    kind: Option<EntityKind>,
    now: &str,
) -> Result<()> {
    validate_virtual_path(virtual_path)?;
    for ancestor in strict_ancestors(virtual_path) {
        let mounted: Option<(Option<String>, Option<String>)> = tx
            .query_row(
                "SELECT te.entity_id, e.kind FROM tree_entries te
             LEFT JOIN entities e ON e.id = te.entity_id
             WHERE te.tree_id = ?1 AND te.virtual_path = ?2",
                params![tree_id, ancestor],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        match mounted {
            None | Some((None, _)) => {}
            Some((Some(_), Some(k))) if k == "group" => {}
            Some((Some(id), Some(k))) => bail!(
                "invalid tree topology: ancestor {ancestor:?} is {k} entity {id}, not a directory"
            ),
            Some((Some(id), None)) => {
                bail!("invalid database data: ancestor {ancestor:?} references missing entity {id}")
            }
        }
    }
    if matches!(kind, Some(EntityKind::File | EntityKind::Symlink)) {
        let (lower, upper) = (format!("{virtual_path}/"), format!("{virtual_path}0"));
        let has_children: i64 = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM tree_entries WHERE tree_id = ?1 AND virtual_path >= ?2 AND virtual_path < ?3)",
            params![tree_id, lower, upper], |r| r.get(0),
        )?;
        if has_children != 0 {
            bail!("invalid tree topology: non-directory {virtual_path:?} has child entries");
        }
    }
    write_entry_tx(
        tx,
        tree_id,
        virtual_path,
        entity_id,
        now,
        next_sync_seq_tx(tx)?,
        now,
    )
}

// 本地操作和已裁决的远程挂载共用。挂载时间来自原节点，摘除时间由本机决定。
pub(super) fn write_entry_tx(
    tx: &Transaction<'_>,
    tree_id: i64,
    virtual_path: &str,
    entity_id: Option<&str>,
    updated_at: &str,
    seq: i64,
    now: &str,
) -> Result<()> {
    if let Some(Some(old_id)) = entry_entity_conn(tx, tree_id, virtual_path)? {
        if Some(old_id.as_str()) != entity_id {
            touch_entity_detached_tx(tx, &old_id, now)?;
        }
    }
    tx.execute(
        "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at, sync_seq)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(tree_id, virtual_path) DO UPDATE SET
             entity_id = excluded.entity_id, updated_at = excluded.updated_at, sync_seq = excluded.sync_seq",
        params![tree_id, virtual_path, entity_id, updated_at, seq],
    )?;
    Ok(())
}

pub(super) fn merge_tombstone_tx(
    tx: &Transaction<'_>,
    tree: &str,
    path: &str,
    deleted: &str,
    source: &str,
) -> Result<()> {
    let current: Option<(String, String)> = tx.query_row(
        "SELECT deleted_at, source_store_id FROM recyclebin WHERE tree_name=?1 AND virtual_path=?2",
        params![tree, path], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((ts, id)) = current {
        if (ts.as_str(), id.as_str()) >= (deleted, source) {
            return Ok(());
        }
    }
    tx.execute("INSERT INTO recyclebin(tree_name,virtual_path,deleted_at,source_store_id,sync_seq)
        VALUES (?1,?2,?3,?4,?5) ON CONFLICT(tree_name,virtual_path) DO UPDATE SET
        deleted_at=excluded.deleted_at, source_store_id=excluded.source_store_id, sync_seq=excluded.sync_seq",
        params![tree,path,deleted,source,next_sync_seq_tx(tx)?])?;
    Ok(())
}

fn record_removal_tx(tx: &Transaction<'_>, tree: &str, path: &str, now: &str) -> Result<()> {
    // 只有独立使用、未绑定数据盘的 MetaDb 可能没有 store_id。
    let source: String = tx.query_row(
        "SELECT COALESCE((SELECT value FROM store_meta WHERE key='store_id'), lower(hex(zeroblob(16))))",
        [], |r| r.get(0))?;
    merge_tombstone_tx(tx, tree, path, now, &source)
}

impl MetaDb {
    pub fn create_tree(&self, name: &str) -> Result<TreeRecord> {
        validate_tree_name(name)?;
        let now = Utc::now();
        let created_at = format_ts(now);
        self.with_tx(move |tx| {
            if find_tree_id(tx, name)?.is_some() {
                bail!("invalid database data: tree already exists: {name}");
            }
            tx.execute(
                "INSERT INTO trees (name, created_at, sync_seq) VALUES (?1, ?2, ?3)",
                params![name, created_at, next_sync_seq_tx(tx)?],
            )?;
            Ok(TreeRecord {
                id: tx.last_insert_rowid(),
                name: name.to_string(),
                created_at: now,
            })
        })
    }

    pub fn get_tree_by_name(&self, name: &str) -> Result<Option<TreeRecord>> {
        validate_tree_name(name)?;
        self.with_conn(|conn| {
            let raw: Option<RawTree> = conn
                .query_row(
                    "SELECT id, name, created_at FROM trees WHERE name = ?1",
                    params![name],
                    select_tree,
                )
                .optional()?;
            raw.map(parse_tree).transpose()
        })
    }

    pub fn list_trees(&self) -> Result<Vec<TreeRecord>> {
        self.with_conn(|conn| {
            let rows = query_all(
                conn,
                "SELECT id, name, created_at FROM trees ORDER BY name",
                [],
                select_tree,
            )?;
            rows.into_iter().map(parse_tree).collect()
        })
    }

    /// 删除整棵树前记录所有路径墓碑，并重置本地孤儿宽限期。
    pub fn delete_tree(&self, name: &str) -> Result<bool> {
        validate_tree_name(name)?;
        let now = now_rfc3339();
        self.with_tx(|tx| {
            let Some(tree_id) = find_tree_id(tx, name)? else { return Ok(false); };
            let paths: Vec<String> = query_all(tx, "SELECT virtual_path FROM tree_entries WHERE tree_id=?1",
                [tree_id], |r| r.get(0))?;
            for path in paths {
                record_removal_tx(tx, name, &path, &now)?;
            }
            tx.execute("UPDATE entities SET detached_at=?1 WHERE id IN (SELECT entity_id FROM tree_entries WHERE tree_id=?2)",
                params![now,tree_id])?;
            Ok(tx.execute("DELETE FROM trees WHERE id = ?1", params![tree_id])? > 0)
        })
    }

    pub fn mount_tree_entry(
        &self,
        tree_name: &str,
        virtual_path: &str,
        entity_id: Option<&str>,
    ) -> Result<TreeEntryRecord> {
        validate_virtual_path(virtual_path)?;
        let now = Utc::now();
        let now_text = format_ts(now);
        self.with_tx(move |tx| {
            let tree_id = resolve_tree_id_tx(tx, tree_name)?;
            let kind = match entity_id {
                None => None,
                Some(id) => {
                    let raw: Option<String> = tx
                        .query_row(
                            "SELECT kind FROM entities WHERE id = ?1",
                            params![id],
                            |r| r.get(0),
                        )
                        .optional()?;
                    let text = raw.ok_or_else(|| anyhow!("not found: entity {id}"))?;
                    Some(
                        text.parse::<EntityKind>()
                            .map_err(|err| anyhow!("invalid database data: {err}"))?,
                    )
                }
            };
            set_tree_entry_tx(tx, tree_id, virtual_path, entity_id, kind, &now_text)?;
            Ok(TreeEntryRecord {
                tree_id,
                virtual_path: virtual_path.to_string(),
                entity_id: entity_id.map(str::to_string),
                updated_at: now,
            })
        })
    }

    pub fn remove_tree_entry(&self, tree_name: &str, virtual_path: &str) -> Result<bool> {
        validate_tree_name(tree_name)?;
        validate_virtual_path(virtual_path)?;
        let now = now_rfc3339();
        self.with_tx(|tx| {
            let Some(tree_id) = find_tree_id(tx, tree_name)? else {
                return Ok(false);
            };
            let previous = entry_entity_conn(tx, tree_id, virtual_path)?;
            let deleted = tx.execute(
                "DELETE FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2",
                params![tree_id, virtual_path],
            )?;
            if deleted > 0 {
                record_removal_tx(tx, tree_name, virtual_path, &now)?;
            }
            if let Some(Some(old_id)) = previous {
                touch_entity_detached_tx(tx, &old_id, &now)?;
            }
            Ok(deleted > 0)
        })
    }

    pub fn list_tree_entries(
        &self,
        tree_name: &str,
        prefix: Option<&str>,
    ) -> Result<Vec<ResolvedTreeEntry>> {
        validate_tree_name(tree_name)?;
        let prefix = match prefix {
            Some(v) if !v.is_empty() => {
                validate_virtual_path(v)?;
                Some(v)
            }
            _ => None,
        };
        self.with_conn(|conn| {
            let tree_id = tree_id_or_err(conn, tree_name)?;
            let base = "SELECT te.tree_id, te.virtual_path, te.entity_id, te.updated_at,
                               e.id, e.kind, e.blob_hash, e.meta_json, e.created_at, e.updated_at
                        FROM tree_entries te LEFT JOIN entities e ON e.id = te.entity_id
                        WHERE te.tree_id = ?1";
            let rows = match prefix {
                None => query_all(conn, &format!("{base} ORDER BY te.virtual_path"), params![tree_id], select_joined)?,
                Some(path) => {
                    let (lower, upper) = (format!("{path}/"), format!("{path}0"));
                    query_all(
                        conn,
                        &format!("{base} AND (te.virtual_path = ?2 OR (te.virtual_path >= ?3 AND te.virtual_path < ?4)) ORDER BY te.virtual_path"),
                        params![tree_id, path, lower, upper], select_joined,
                    )?
                }
            };
            let mut out = Vec::with_capacity(rows.len());
            for (row_tree_id, virtual_path, entry_entity_id, updated_at, entity) in rows {
                validate_virtual_path(&virtual_path)?;
                if let Some(expected) = &entry_entity_id {
                    if entity.is_none() {
                        bail!("invalid database data: tree entry {virtual_path:?} references missing entity {expected}");
                    }
                } else if entity.is_some() {
                    bail!("invalid database data: tree entry {virtual_path:?} has entity without entity_id");
                }
                out.push(ResolvedTreeEntry { tree_id: row_tree_id, virtual_path, entity, updated_at: parse_ts(&updated_at)? });
            }
            Ok(out)
        })
    }

    /// 单次 `LEFT JOIN` 读出整棵树（或子树）的完整蓝图，供 `materialize` 和 `export` 共用：
    /// 1. 校验树名和每条虚拟路径，明确区分 `entity_id IS NULL`（合法空目录）和外键损坏（直接报错）。
    /// 2. 自动为深层路径补齐隐式父目录 `TreeItem::Dir`，并在读取阶段再次检查文件/软链不能有子项（防外部改坏 DB）。
    pub fn load_tree_plan(&self, tree_name: &str, prefix: Option<&str>) -> Result<TreePlan> {
        self.load_tree_plan_with_meta(tree_name, prefix, |_, _| {})
    }

    /// 导出还需要投影蓝图中省略的目录和软链元数据，从同一次查询取出，避免二次读库。
    pub(crate) fn load_tree_plan_with_meta(
        &self,
        tree_name: &str,
        prefix: Option<&str>,
        mut on_non_file: impl FnMut(&str, &EntityMeta),
    ) -> Result<TreePlan> {
        validate_tree_name(tree_name)?;
        let mut entries = BTreeMap::new();
        for entry in self.list_tree_entries(tree_name, prefix)? {
            let path = entry.virtual_path;
            if let Some(entity) = &entry.entity {
                if matches!(entity.kind, EntityKind::Group | EntityKind::Symlink) {
                    on_non_file(&path, &entity.meta);
                }
            }
            let mut item = match entry.entity {
                None => TreeItem::EmptyDir,
                Some(entity) => match entity.kind {
                    EntityKind::Group => TreeItem::Dir,
                    EntityKind::File => TreeItem::File {
                        hash: entity.blob_hash.ok_or_else(|| {
                            anyhow!(
                                "invalid database data: file entity {} has no blob_hash",
                                entity.id
                            )
                        })?,
                        meta: entity.meta,
                    },
                    EntityKind::Symlink => TreeItem::Symlink(
                        entity
                            .meta
                            .symlink_target
                            .filter(|t| !t.is_empty())
                            .ok_or_else(|| {
                                anyhow!(
                                    "invalid database data: symlink entity {} has empty target",
                                    entity.id
                                )
                            })?,
                    ),
                },
            };
            for ancestor in strict_ancestors(&path) {
                match entries.entry(ancestor.to_string()) {
                    Entry::Vacant(slot) => {
                        slot.insert(TreeItem::Dir);
                    }
                    Entry::Occupied(mut slot) => {
                        if !matches!(slot.get(), TreeItem::Dir | TreeItem::EmptyDir) {
                            bail!("invalid database data: {path:?} has non-directory ancestor {ancestor:?}");
                        }
                        if matches!(slot.get(), TreeItem::EmptyDir) {
                            slot.insert(TreeItem::Dir);
                        }
                    }
                }
            }
            if has_child(&entries, &path) {
                match item {
                    TreeItem::EmptyDir => item = TreeItem::Dir,
                    TreeItem::Dir => {}
                    _ => bail!("invalid database data: non-directory {path:?} has child entries"),
                }
            }
            entries.insert(path, item);
        }
        Ok(TreePlan {
            tree_name: tree_name.to_string(),
            entries,
        })
    }

    /// 建立实体父子关系：拒绝自环，在写事务内用 `WITH RECURSIVE` 确认 `child_id` 无法到达 `parent_id` 后才写入，防 DAG 成环。
    pub fn add_relation(
        &self,
        parent_id: &str,
        child_id: &str,
        rel_name: &str,
    ) -> Result<EntityRelationRecord> {
        if parent_id == child_id {
            bail!("entity relation cycle detected: {parent_id} -> {child_id}");
        }
        if rel_name.is_empty() {
            bail!("invalid entity relation: rel_name must not be empty");
        }
        self.with_tx(|tx| {
            if !entity_exists_conn(tx, parent_id)? { bail!("not found: entity {parent_id}"); }
            if !entity_exists_conn(tx, child_id)? { bail!("not found: entity {child_id}"); }
            let reaches: i64 = tx.query_row(
                "WITH RECURSIVE reachable(id) AS (
                     SELECT ?1 UNION
                     SELECT r.child_id FROM entity_relations r JOIN reachable ON r.parent_id = reachable.id
                 )
                 SELECT EXISTS(SELECT 1 FROM reachable WHERE id = ?2)",
                params![child_id, parent_id], |r| r.get(0),
            )?;
            if reaches != 0 { bail!("entity relation cycle detected: {parent_id} -> {child_id}"); }
            tx.execute(
                "INSERT INTO entity_relations (parent_id, child_id, rel_name) VALUES (?1, ?2, ?3)
                 ON CONFLICT(parent_id, child_id) DO UPDATE SET rel_name = excluded.rel_name",
                params![parent_id, child_id, rel_name],
            )?;
            Ok(EntityRelationRecord { parent_id: parent_id.to_string(), child_id: child_id.to_string(), rel_name: rel_name.to_string() })
        })
    }

    pub fn remove_relation(&self, parent_id: &str, child_id: &str) -> Result<bool> {
        let now = now_rfc3339();
        self.with_tx(|tx| {
            let deleted = tx.execute(
                "DELETE FROM entity_relations WHERE parent_id = ?1 AND child_id = ?2",
                params![parent_id, child_id],
            )?;
            if deleted > 0 {
                touch_entity_detached_tx(tx, parent_id, &now)?;
                touch_entity_detached_tx(tx, child_id, &now)?;
            }
            Ok(deleted > 0)
        })
    }

    pub fn list_relations(&self, entity_id: &str) -> Result<Vec<EntityRelationRecord>> {
        self.with_conn(|conn| {
            query_all(
                conn,
                "SELECT parent_id, child_id, rel_name FROM entity_relations
                 WHERE parent_id = ?1 OR child_id = ?1 ORDER BY parent_id, child_id",
                params![entity_id],
                |r| {
                    Ok(EntityRelationRecord {
                        parent_id: r.get(0)?,
                        child_id: r.get(1)?,
                        rel_name: r.get(2)?,
                    })
                },
            )
        })
    }
}
