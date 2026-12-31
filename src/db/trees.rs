//! 目录树、树挂载拓扑校验、共享投影/导出蓝图 `TreePlan` 与实体关系 DAG 判环。
//! - 管什么：管理多棵虚拟目录树和实体父子关系，并统一用单次 `LEFT JOIN` 产出给 `materialize` 和 `export` 共用的 `TreePlan`。
//! - 会改哪里：读写树、挂载、关系和删除墓碑，摘除引用时刷新 `entities.detached_at`。
//! - 绝不会碰什么：不直接碰硬盘；写库和读库双向拦住非法树名、悬空外键和“文件/软链下面挂子节点”的坏拓扑。
use std::collections::BTreeMap;

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};

use super::{
    business, decode_entity_row, entity_exists_conn, format_ts, next_sync_seq_tx, now_rfc3339,
    parse_ts, query_all, query_opt, timestamp, touch_entity_detached_tx, MetaDb,
};
use crate::model::{
    validate_tree_name, validate_virtual_path, BlobHash, EntityKind, EntityMeta,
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

fn select_tree(row: &Row<'_>) -> Result<TreeRecord> {
    let name: String = row.get(1)?;
    validate_tree_name(&name)?;
    Ok(TreeRecord {
        id: row.get(0)?,
        name,
        created_at: timestamp(row, 2)?,
    })
}

fn select_joined(row: &Row<'_>) -> Result<ResolvedTreeEntry> {
    let virtual_path: String = row.get(1)?;
    validate_virtual_path(&virtual_path)?;
    let entity = match row.get::<_, Option<String>>(2)? {
        None => None,
        Some(id) => {
            if row.get_ref(4)? == rusqlite::types::ValueRef::Null {
                bail!("invalid database data: tree entry {virtual_path:?} references missing entity {id}");
            }
            Some(decode_entity_row(row, 4)?)
        }
    };
    Ok(ResolvedTreeEntry {
        tree_id: row.get(0)?,
        virtual_path,
        entity,
        updated_at: timestamp(row, 3)?,
    })
}

pub(super) fn find_tree_id(conn: &Connection, name: &str) -> Result<Option<i64>> {
    Ok(conn
        .query_row("SELECT id FROM trees WHERE name = ?1", params![name], |r| {
            r.get(0)
        })
        .optional()?)
}

pub(super) fn tree_id_or_err(conn: &Connection, name: &str) -> Result<i64> {
    validate_tree_name(name)?;
    find_tree_id(conn, name)?.ok_or_else(|| anyhow!("not found: tree {name}"))
}

pub(super) struct Mount {
    pub id: Option<String>,
    pub at: DateTime<Utc>,
    pub kind: Option<EntityKind>,
}

impl Mount {
    pub fn is_leaf(&self) -> bool {
        matches!(self.kind, Some(EntityKind::File | EntityKind::Symlink))
    }
}

pub(super) fn mounted(conn: &Connection, tree: i64, path: &str) -> Result<Option<Mount>> {
    query_opt(
        conn,
        "SELECT te.entity_id, te.updated_at, e.kind FROM tree_entries te
         LEFT JOIN entities e ON e.id=te.entity_id WHERE te.tree_id=?1 AND te.virtual_path=?2",
        params![tree, path],
        |r| {
            let id: Option<String> = r.get(0)?;
            let kind: Option<String> = r.get(2)?;
            if let (Some(id), None) = (&id, &kind) {
                bail!("invalid database data: tree entry {path:?} references missing entity {id}");
            }
            Ok(Mount {
                id,
                at: timestamp(r, 1)?,
                kind: kind.map(|k| k.parse()).transpose()?,
            })
        },
    )
}

pub(super) fn has_children(conn: &Connection, tree: i64, path: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM tree_entries WHERE tree_id=?1 AND virtual_path>=?2 AND virtual_path<?3",
        )?
        .exists(params![tree, format!("{path}/"), format!("{path}0")])?)
}

pub(super) fn detach(
    tx: &Transaction<'_>,
    tree: i64,
    path: &str,
    id: Option<&str>,
    now: &str,
) -> Result<()> {
    tx.execute(
        "DELETE FROM tree_entries WHERE tree_id=?1 AND virtual_path=?2",
        params![tree, path],
    )?;
    if let Some(id) = id {
        touch_entity_detached_tx(tx, id, now)?;
    }
    Ok(())
}

pub(super) fn strict_ancestors(path: &str) -> impl Iterator<Item = &str> + '_ {
    path.match_indices('/').map(move |(i, _)| &path[..i])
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
        if mounted(tx, tree_id, ancestor)?.is_some_and(|m| m.is_leaf()) {
            bail!("invalid tree topology: ancestor {ancestor:?} is not a directory");
        }
    }
    if matches!(kind, Some(EntityKind::File | EntityKind::Symlink))
        && has_children(tx, tree_id, virtual_path)?
    {
        bail!("invalid tree topology: non-directory {virtual_path:?} has child entries");
    }
    write_entry_tx(tx, tree_id, virtual_path, entity_id, now, now)
}

// 本地操作和已裁决的远程挂载共用。挂载时间来自原节点，摘除时间由本机决定。
pub(super) fn write_entry_tx(
    tx: &Transaction<'_>,
    tree_id: i64,
    virtual_path: &str,
    entity_id: Option<&str>,
    updated_at: &str,
    now: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE entities SET detached_at=?1 WHERE id IS NOT ?2 AND id=(
         SELECT entity_id FROM tree_entries WHERE tree_id=?3 AND virtual_path=?4)",
        params![now, entity_id, tree_id, virtual_path],
    )?;
    tx.execute(
        "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at, sync_seq)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(tree_id, virtual_path) DO UPDATE SET
             entity_id = excluded.entity_id, updated_at = excluded.updated_at, sync_seq = excluded.sync_seq",
        params![tree_id, virtual_path, entity_id, updated_at, next_sync_seq_tx(tx)?],
    )?;
    Ok(())
}

pub(super) fn merge_tombstone_tx(tx: &Transaction<'_>, t: &crate::sync::Tombstone) -> Result<()> {
    let deleted = format_ts(t.deleted_at);
    let current: Option<(String, String)> = tx.query_row(
        "SELECT deleted_at, source_store_id FROM recyclebin WHERE tree_name=?1 AND virtual_path=?2",
        params![t.tree_name,t.virtual_path], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    if let Some((ts, id)) = current {
        if (ts, id) >= (deleted.clone(), t.source_store_id.clone()) {
            return Ok(());
        }
    }
    tx.execute(
        "INSERT INTO recyclebin(tree_name,virtual_path,deleted_at,source_store_id,sync_seq,removed_id,removed_version,removed_hash)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(tree_name,virtual_path) DO UPDATE SET
         deleted_at=excluded.deleted_at,source_store_id=excluded.source_store_id,sync_seq=excluded.sync_seq,
         removed_id=excluded.removed_id,removed_version=excluded.removed_version,removed_hash=excluded.removed_hash",
        params![t.tree_name,t.virtual_path,deleted,t.source_store_id,next_sync_seq_tx(tx)?,t.removed_id,t.removed_version,t.removed_hash])?;
    Ok(())
}

fn record_removal_tx(tx: &Transaction<'_>, tree: &str, path: &str, now: &str) -> Result<()> {
    let source: String = tx.query_row(
        "SELECT COALESCE((SELECT value FROM store_meta WHERE key='store_id'), lower(hex(zeroblob(16))))",
        [], |r| r.get(0))?;
    let (removed_id,removed_version,removed_hash)=tx.query_row(
        "SELECT e.id,(SELECT MAX(version) FROM entity_versions WHERE entity_id=e.id),e.blob_hash
         FROM tree_entries te JOIN trees t ON t.id=te.tree_id LEFT JOIN entities e ON e.id=te.entity_id
         WHERE t.name=?1 AND te.virtual_path=?2", params![tree,path],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    merge_tombstone_tx(
        tx,
        &crate::sync::Tombstone {
            tree_name: tree.into(),
            virtual_path: path.into(),
            deleted_at: parse_ts(now)?,
            source_store_id: source,
            removed_id,
            removed_version,
            removed_hash,
        },
    )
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
            query_opt(
                conn,
                "SELECT id, name, created_at FROM trees WHERE name=?1",
                [name],
                select_tree,
            )
        })
    }

    pub fn list_trees(&self) -> Result<Vec<TreeRecord>> {
        self.with_conn(|conn| {
            query_all(
                conn,
                "SELECT id, name, created_at FROM trees ORDER BY name",
                [],
                select_tree,
            )
        })
    }

    /// 删除整棵树前记录所有路径墓碑，并重置本地孤儿宽限期。
    pub fn delete_tree(&self, name: &str) -> Result<bool> {
        validate_tree_name(name)?;
        let now = now_rfc3339();
        self.with_tx(|tx| {
            let Some(tree_id) = find_tree_id(tx, name)? else { return Ok(false); };
            business::record_delete(tx,"tree",name,"",vec![])?;
            let paths: Vec<String> = query_all(tx, "SELECT virtual_path FROM tree_entries WHERE tree_id=?1",
                [tree_id], |r| Ok(r.get(0)?))?;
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
            let tree_id = tree_id_or_err(tx, tree_name)?;
            let kind = entity_id
                .map(|id| {
                    query_opt(tx, "SELECT kind FROM entities WHERE id=?1", [id], |r| {
                        r.get_ref(0)?.as_str()?.parse::<EntityKind>()
                    })?
                    .ok_or_else(|| anyhow!("not found: entity {id}"))
                })
                .transpose()?;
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
            let Some(old) = mounted(tx, tree_id, virtual_path)? else {
                return Ok(false);
            };
            record_removal_tx(tx, tree_name, virtual_path, &now)?;
            detach(tx, tree_id, virtual_path, old.id.as_deref(), &now)?;
            Ok(true)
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
            match prefix {
                None => query_all(conn, &format!("{base} ORDER BY te.virtual_path"), params![tree_id], select_joined),
                Some(path) => {
                    let (lower, upper) = (format!("{path}/"), format!("{path}0"));
                    query_all(
                        conn,
                        &format!("{base} AND (te.virtual_path = ?2 OR (te.virtual_path >= ?3 AND te.virtual_path < ?4)) ORDER BY te.virtual_path"),
                        params![tree_id, path, lower, upper], select_joined,
                    )
                }
            }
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
        let mut entries = BTreeMap::new();
        for entry in self.list_tree_entries(tree_name, prefix)? {
            let path = entry.virtual_path;
            if let Some(entity) = &entry.entity {
                if matches!(entity.kind, EntityKind::Group | EntityKind::Symlink) {
                    on_non_file(&path, &entity.meta);
                }
            }
            let item = match entry.entity {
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
                            .expect("validated symlink target"),
                    ),
                },
            };
            // SQL 按路径排序，父路径总在子项前出现。
            for ancestor in strict_ancestors(&path) {
                let parent = entries.entry(ancestor.to_owned()).or_insert(TreeItem::Dir);
                match parent {
                    TreeItem::Dir => (),
                    TreeItem::EmptyDir => *parent = TreeItem::Dir,
                    _ => bail!(
                        "invalid database data: {path:?} has non-directory ancestor {ancestor:?}"
                    ),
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
            if business::would_cycle(tx,parent_id,child_id,false)? {
                bail!("entity relation cycle detected: {parent_id} -> {child_id}");
            }
            tx.execute(
                "INSERT INTO entity_relations (parent_id, child_id, rel_name, updated_at, sync_seq) VALUES (?1, ?2, ?3,?4,?5)
                 ON CONFLICT(parent_id, child_id) DO UPDATE SET rel_name = excluded.rel_name,
                 updated_at=excluded.updated_at,sync_seq=excluded.sync_seq,active=1",
                params![parent_id, child_id, rel_name,now_rfc3339(),next_sync_seq_tx(tx)?],
            )?;
            Ok(EntityRelationRecord { parent_id: parent_id.to_string(), child_id: child_id.to_string(), rel_name: rel_name.to_string() })
        })
    }

    pub fn remove_relation(&self, parent_id: &str, child_id: &str) -> Result<bool> {
        self.with_tx(|tx| {
            let Some(r) = business::edge(tx, parent_id, child_id)? else {
                return Ok(false);
            };
            let mut seen = vec![business::fingerprint(&r.data())];
            seen.extend(r.peer_label);
            business::record_delete(tx, "relation", parent_id, child_id, seen)?;
            business::unlink(tx, parent_id, child_id)
        })
    }

    pub fn list_relations(&self, entity_id: &str) -> Result<Vec<EntityRelationRecord>> {
        self.with_conn(|conn| {
            query_all(
                conn,
                "SELECT parent_id, child_id, rel_name FROM entity_relations
                 WHERE active=1 AND (parent_id = ?1 OR child_id = ?1) ORDER BY parent_id, child_id",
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
