//! SQLite 实体、历史版本、批量入库事务、`mirror_state` 与 GC 活跃/孤儿集合查询。
//! - 管什么：把单批入库、版本追加、元数据原子 patch、孤儿筛选与 Blob 销账全部收口在事务原语里。
//! - 会改哪里：只读写 SQLite 的 `blobs`/`entities`/`entity_versions`/`tree_entries`/`ingest_clues`/`mirror_state` 表。
//! - 绝不会碰什么：绝不直接碰硬盘上的 `blobs/`、`views/` 或用户源目录。
use std::collections::{HashMap, HashSet};

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, Transaction};

use super::trees::{resolve_tree_id_tx, set_tree_entry_tx};
use super::*;
use crate::model::{
    generate_ulid, new_entity_id, validate_tree_name, validate_virtual_path, BlobHash, EntityKind,
    EntityRecord, EntityVersionRecord, IngestBatchItem, IngestBatchResult, IngestClueRecord,
    MirrorStateInput, MirrorStateRecord, NewEntityInput, OrphanGcReport,
};

type RawVersion = (String, i64, String, String);
type RawClue = (String, String, String, String, String, String);
type RawMirror = (String, String, i64, String, String, String);

fn require_entity_conn(conn: &Connection, id: &str) -> Result<EntityRecord> {
    get_entity_conn(conn, id)?.ok_or_else(|| anyhow!("not found: entity {id}"))
}

/// 全仓唯一的版本追加入口：在现有事务内把实体版本号单调加 1 写入 `entity_versions`（历史版本永久受 GC 保护）。
fn append_version_tx(
    tx: &Transaction<'_>,
    entity_id: &str,
    blob_hash: &BlobHash,
    now: &str,
) -> Result<i64> {
    let version: i64 = tx.query_row(
        "SELECT COALESCE(MAX(version), 0) + 1 FROM entity_versions WHERE entity_id = ?1",
        params![entity_id],
        |r| r.get(0),
    )?;
    tx.execute(
        "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at) VALUES (?1, ?2, ?3, ?4)",
        params![entity_id, version, blob_hash.as_str(), now])?;
    Ok(version)
}

fn upsert_mirror_state_tx(tx: &Transaction<'_>, input: &MirrorStateInput, now: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO mirror_state (source_id, rel_path, size, mtime, blob_hash, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(source_id, rel_path) DO UPDATE SET size = excluded.size, mtime = excluded.mtime,
             blob_hash = excluded.blob_hash, updated_at = excluded.updated_at",
        params![input.source_id, input.rel_path, size_to_i64(input.size)?, format_ts(input.mtime),
            input.blob_hash.as_str(), now])?;
    Ok(())
}

pub(super) fn trees_mounting_entity_tx(
    tx: &Transaction<'_>,
    entity_id: &str,
) -> Result<Vec<String>> {
    let names: Vec<String> = query_all(
        tx,
        "SELECT DISTINCT t.name FROM tree_entries te JOIN trees t ON t.id = te.tree_id
         WHERE te.entity_id = ?1 ORDER BY t.name",
        params![entity_id],
        |r| r.get(0),
    )?;
    names.iter().try_for_each(|name| validate_tree_name(name))?;
    Ok(names)
}

fn active_blob_hashes_conn(
    conn: &Connection,
    excluded: &HashSet<&str>,
) -> Result<HashSet<BlobHash>> {
    let rows: Vec<(String, String)> = query_all(
        conn,
        "SELECT blob_hash, id FROM entities WHERE blob_hash IS NOT NULL
         UNION ALL SELECT blob_hash, entity_id FROM entity_versions",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let mut active = HashSet::new();
    for (hash, entity_id) in rows {
        if !excluded.contains(entity_id.as_str()) {
            active.insert(parse_blob_hash_str(&hash, "active blob hash")?);
        }
    }
    Ok(active)
}

impl MetaDb {
    pub fn create_entity(&self, input: NewEntityInput) -> Result<EntityRecord> {
        let now = Utc::now();
        let ts = format_ts(now);
        self.with_tx(|tx| {
            let id = match input.id {
                Some(id) if id.trim().is_empty() => bail!("invalid database data: entity id must not be empty"),
                Some(id) => id,
                None => new_entity_id(),
            };
            validate_kind_blob_rule(input.kind, input.blob_hash.as_ref())?;
            let (meta, meta_json) = validate_meta_json(&input.meta_json, input.kind)?;
            if let Some(hash) = &input.blob_hash {
                if get_raw_blob_conn(tx, hash)?.is_none() { bail!("not found: blob {hash}"); }
            }
            tx.execute(
                "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at, sync_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?6)",
                params![id, input.kind.as_str(), input.blob_hash.as_ref().map(BlobHash::as_str), meta_json, ts, next_sync_seq_tx(tx)?])?;
            if input.kind == EntityKind::File {
                if let Some(hash) = &input.blob_hash { append_version_tx(tx, &id, hash, &ts)?; }
            }
            Ok(EntityRecord { id, kind: input.kind, blob_hash: input.blob_hash, meta, meta_json,
                created_at: now, updated_at: now })
        })
    }

    pub fn get_entity(&self, id: &str) -> Result<Option<EntityRecord>> {
        self.with_conn(|conn| get_entity_conn(conn, id))
    }

    pub fn update_entity_meta(&self, id: &str, meta_json: &str) -> Result<EntityRecord> {
        let ts = now_rfc3339();
        self.with_tx(|tx| {
            let existing = require_entity_conn(tx, id)?;
            let (_, canonical) = validate_meta_json(meta_json, existing.kind)?;
            tx.execute(
                "UPDATE entities SET meta_json = ?1, updated_at = ?2, sync_seq = ?4 WHERE id = ?3",
                params![canonical, ts, id, next_sync_seq_tx(tx)?],
            )?;
            require_entity_conn(tx, id)
        })
    }

    /// 单事务局部修改实体元数据：把读旧值、合并字段、白名单校验和写回锁在同一写事务里，纯改元数据不追加版本。
    pub fn patch_entity_meta(
        &self,
        id: &str,
        mtime: Option<String>,
        mode: Option<u32>,
        uid: Option<Option<u32>>,
        gid: Option<Option<u32>>,
        symlink_target: Option<String>,
    ) -> Result<EntityRecord> {
        let now = Utc::now();
        let ts = format_ts(now);
        self.with_tx(|tx| {
            let existing = require_entity_conn(tx, id)?;
            let mut meta = existing.meta;
            if let Some(mtime) = mtime {
                meta.mtime = mtime;
            }
            if let Some(mode) = mode {
                meta.mode = mode;
            }
            if let Some(uid) = uid {
                meta.uid = uid;
            }
            if let Some(gid) = gid {
                meta.gid = gid;
            }
            if let Some(target) = symlink_target {
                meta.symlink_target = Some(target);
            }
            let (meta, meta_json) = validate_meta_json(&meta.to_json()?, existing.kind)?;
            tx.execute(
                "UPDATE entities SET meta_json = ?1, updated_at = ?2, sync_seq = ?4 WHERE id = ?3",
                params![meta_json, ts, id, next_sync_seq_tx(tx)?],
            )?;
            Ok(EntityRecord {
                id: existing.id,
                kind: existing.kind,
                blob_hash: existing.blob_hash,
                meta,
                meta_json,
                created_at: existing.created_at,
                updated_at: now,
            })
        })
    }

    /// 单事务替换文件实体的 Blob 指向：确保新 Blob 已登记、单调追加一条历史版本，再切当前指针（旧版本仍受 GC 保护）。
    pub fn replace_entity_blob(
        &self,
        id: &str,
        new_hash: &BlobHash,
        new_size: u64,
        meta_json: Option<&str>,
    ) -> Result<(EntityRecord, i64)> {
        let now = Utc::now();
        let ts = format_ts(now);
        self.with_tx(|tx| {
            let existing = require_entity_conn(tx, id)?;
            if existing.kind == EntityKind::Symlink {
                bail!("invalid database data: entity {id} is a symlink entity");
            }
            let (meta, canonical) = match meta_json {
                Some(json) => validate_meta_json(json, existing.kind)?,
                None => (existing.meta, existing.meta_json),
            };
            ensure_blob_tx(tx, new_hash, new_size, &ts)?;
            let version = append_version_tx(tx, id, new_hash, &ts)?;
            tx.execute(
                "UPDATE entities SET blob_hash = ?1, meta_json = ?2, updated_at = ?3, sync_seq = ?5 WHERE id = ?4",
                params![new_hash.as_str(), canonical, ts, id, next_sync_seq_tx(tx)?],
            )?;
            Ok((
                EntityRecord {
                    id: existing.id,
                    kind: existing.kind,
                    blob_hash: Some(new_hash.clone()),
                    meta,
                    meta_json: canonical,
                    created_at: existing.created_at,
                    updated_at: now,
                },
                version,
            ))
        })
    }

    pub fn list_entity_versions(&self, entity_id: &str) -> Result<Vec<EntityVersionRecord>> {
        self.with_conn(|conn| list_entity_versions_conn(conn, entity_id))
    }

    pub fn list_ingest_clues(&self, entity_id: &str) -> Result<Vec<IngestClueRecord>> {
        self.with_conn(|conn| list_ingest_clues_conn(conn, entity_id))
    }

    pub fn get_mirror_state(
        &self,
        source_id: &str,
        rel_path: &str,
    ) -> Result<Option<MirrorStateRecord>> {
        self.with_conn(|conn| {
            let raw: Option<RawMirror> = query_opt(
                conn,
                "SELECT source_id, rel_path, size, mtime, blob_hash, updated_at
                 FROM mirror_state WHERE source_id = ?1 AND rel_path = ?2",
                params![source_id, rel_path],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )?;
            raw.map(
                |(source_id, rel_path, size, mtime, blob_hash, updated_at)| {
                    Ok(MirrorStateRecord {
                        source_id,
                        rel_path,
                        size: size_from_i64(size)?,
                        mtime: parse_ts(&mtime)?,
                        blob_hash: parse_blob_hash_str(&blob_hash, "mirror_state.blob_hash")?,
                        updated_at: parse_ts(&updated_at)?,
                    })
                },
            )
            .transpose()
        })
    }

    pub fn get_mirror_tree_entry(
        &self,
        tree_name: &str,
        virtual_path: &str,
    ) -> Result<Option<(EntityKind, Option<BlobHash>, String)>> {
        validate_virtual_path(virtual_path)?;
        self.with_conn(|conn| {
            let raw: Option<(String, Option<String>, String)> = query_opt(
                conn,
                "SELECT e.kind, e.blob_hash, e.meta_json FROM tree_entries te
                 JOIN trees t ON t.id = te.tree_id JOIN entities e ON e.id = te.entity_id
                 WHERE t.name = ?1 AND te.virtual_path = ?2",
                params![tree_name, virtual_path],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            raw.map(|(kind, blob_hash, meta_json)| {
                Ok((
                    kind.parse::<EntityKind>()?,
                    blob_hash
                        .map(|h| parse_blob_hash_str(&h, "entities.blob_hash"))
                        .transpose()?,
                    meta_json,
                ))
            })
            .transpose()
        })
    }

    pub fn delete_mirror_state(&self, source_id: &str, rel_path: &str) -> Result<bool> {
        self.with_tx(|tx| {
            let deleted = tx.execute(
                "DELETE FROM mirror_state WHERE source_id = ?1 AND rel_path = ?2",
                params![source_id, rel_path],
            )?;
            Ok(deleted > 0)
        })
    }

    pub fn ingest_batch(&self, items: &[IngestBatchItem]) -> Result<IngestBatchResult> {
        self.ingest_batch_with_verified(items, &[])
    }

    /// 单事务批量提交入库数据的核心入口：
    /// 1. 同一棵树只查一次 `tree_id` 并缓存，逐条校验类型、Blob 规则和元数据白名单。
    /// 2. 目标路径已有同类型实体则原地更新（文件追加新版本），并查出挂了该实体的**全部树名**记入 `affected_trees`；类型变了或新路径则建新实体。
    /// 3. 统一调用 `set_tree_entry_tx` 挂载树条目（强校验树拓扑并刷新被顶替旧实体的 `detached_at`），再更新 `mirror_state` 与 `ingest_clues`。
    ///
    /// 中途报错或断电状态：整批在同一个 SQLite 事务内，任意一条失败都会整批回滚，不会留下半套记录。
    pub fn ingest_batch_with_verified(
        &self,
        items: &[IngestBatchItem],
        verified_blobs: &[BlobHash],
    ) -> Result<IngestBatchResult> {
        let now = Utc::now();
        let ts = format_ts(now);
        self.with_tx(|tx| {
            let mut result = IngestBatchResult::default();
            let mut tree_ids: HashMap<String, i64> = HashMap::new();
            for item in items {
                validate_virtual_path(&item.virtual_path)?;
                let tree_id = match tree_ids.get(&item.tree_name) {
                    Some(&id) => id,
                    None => {
                        let id = resolve_tree_id_tx(tx, &item.tree_name)?;
                        tree_ids.insert(item.tree_name.clone(), id);
                        id
                    }
                };
                let is_file = item.kind == EntityKind::File;
                let has_blob = item.blob_hash.is_some() || item.blob_size.is_some();
                if is_file && (item.blob_hash.is_none() || item.blob_size.is_none()) {
                    bail!("invalid database data: file ingest item requires blob_hash and blob_size");
                }
                if !is_file && has_blob {
                    bail!("invalid database data: non-file ingest item must not carry blob data");
                }
                validate_kind_blob_rule(item.kind, item.blob_hash.as_ref())?;
                let (meta, canonical) = validate_meta_json(&item.meta_json, item.kind)?;
                if let (Some(hash), Some(size)) = (&item.blob_hash, item.blob_size) {
                    if ensure_blob_tx(tx, hash, size, &ts)? { result.blobs_created += 1 } else { result.blobs_existing += 1 }
                }
                let existing_id: Option<String> = query_opt(tx,
                    "SELECT entity_id FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2",
                    params![tree_id, item.virtual_path], |r| r.get::<_, Option<String>>(0))?.flatten();
                let existing = match existing_id.as_deref() {
                    Some(id) => get_entity_conn(tx, id)?,
                    None => None,
                };
                let entity_id = match existing {
                    Some(entity) if entity.kind == item.kind => {
                        result.entities_updated += 1;
                        if let Some(hash) = &item.blob_hash {
                            append_version_tx(tx, &entity.id, hash, &ts)?;
                            result.versions_appended += 1;
                            tx.execute(
                                "UPDATE entities SET blob_hash = ?1, meta_json = ?2, updated_at = ?3, sync_seq = ?5 WHERE id = ?4",
                                params![hash.as_str(), canonical, ts, entity.id, next_sync_seq_tx(tx)?])?;
                        } else {
                            tx.execute("UPDATE entities SET meta_json = ?1, updated_at = ?2, sync_seq = ?4 WHERE id = ?3",
                                params![canonical, ts, entity.id, next_sync_seq_tx(tx)?])?;
                        }
                        for tree_name in trees_mounting_entity_tx(tx, &entity.id)? {
                            result.affected_trees.insert(tree_name);
                        }
                        entity.id
                    }
                    _ => {
                        let id = new_entity_id();
                        tx.execute(
                            "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at, sync_seq) VALUES (?1, ?2, ?3, ?4, ?5, ?5, ?6)",
                            params![id, item.kind.as_str(), item.blob_hash.as_ref().map(BlobHash::as_str), canonical, ts, next_sync_seq_tx(tx)?])?;
                        if let Some(hash) = &item.blob_hash {
                            append_version_tx(tx, &id, hash, &ts)?;
                            result.versions_appended += 1;
                        }
                        result.entities_created += 1;
                        id
                    }
                };
                // 原地更新实体内容不算重新挂载，保留删除裁决所需的挂载时间。
                if existing_id.as_ref() != Some(&entity_id) {
                    set_tree_entry_tx(tx, tree_id, &item.virtual_path, Some(&entity_id), Some(item.kind), &ts)?;
                }
                result.affected_trees.insert(item.tree_name.clone());
                if let (Some(source_id), Some(hash), Some(size)) = (&item.source_id, &item.blob_hash, item.blob_size) {
                    let rel_path = item.rel_path.as_deref().filter(|p| !p.is_empty()).unwrap_or(&item.virtual_path);
                    let mtime = match &item.clue { Some(clue) => clue.mtime, None => parse_ts(&meta.mtime)? };
                    upsert_mirror_state_tx(tx, &MirrorStateInput {
                        source_id: source_id.clone(), rel_path: rel_path.to_string(), size, mtime, blob_hash: hash.clone(),
                    }, &ts)?;
                    result.mirror_states_updated += 1;
                }
                if let Some(clue) = &item.clue {
                    tx.execute(
                        "INSERT INTO ingest_clues (id, entity_id, source_host, orig_path, mtime, ingested_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                        params![generate_ulid(), entity_id, clue.source_host, clue.orig_path, format_ts(clue.mtime), ts])?;
                    result.clues_recorded += 1;
                }
            }
            // 等本批 Blob 全部入库后再统一刷新校验时间；仍未入库的哈希只会更新零行。
            if !verified_blobs.is_empty() {
                let mut update = tx.prepare("UPDATE blobs SET verified_at = ?1 WHERE hash = ?2")?;
                for hash in verified_blobs {
                    update.execute(params![ts, hash.as_str()])?;
                }
            }
            Ok(result)
        })
    }

    pub fn active_blob_hashes(&self) -> Result<HashSet<BlobHash>> {
        self.with_conn(|conn| active_blob_hashes_conn(conn, &HashSet::new()))
    }

    /// 筛出既没挂在任何树、也没连在任何关系上的孤儿实体；用修改和摘除时间的较大值 判断是否熬过宽限期。
    pub fn list_eligible_orphan_entities(
        &self,
        grace: Duration,
        now: DateTime<Utc>,
    ) -> Result<(usize, Vec<String>)> {
        let cutoff = now
            .checked_sub_signed(grace)
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
        self.with_conn(|conn| {
            let rows: Vec<(String, String)> = query_all(conn,
                "SELECT e.id, MAX(e.updated_at, COALESCE(e.detached_at, '')) FROM entities e
                 WHERE NOT EXISTS (SELECT 1 FROM tree_entries te WHERE te.entity_id = e.id)
                   AND NOT EXISTS (SELECT 1 FROM entity_relations r WHERE r.parent_id = e.id OR r.child_id = e.id)
                 ORDER BY e.id", [], |r| Ok((r.get(0)?, r.get(1)?)))?;
            let total = rows.len();
            let mut eligible = Vec::new();
            for (id, updated_at) in rows {
                if parse_ts(&updated_at)? <= cutoff { eligible.push(id); }
            }
            Ok((total, eligible))
        })
    }

    /// 模拟删掉一批孤儿实体后，剩余实体与所有历史版本仍引用的活跃 Blob 集合（保证 `--dry-run --prune-orphans` 算得跟真删一样准）。
    pub fn active_blob_hashes_excluding_entities(
        &self,
        excluded_entity_ids: &[String],
    ) -> Result<HashSet<BlobHash>> {
        let excluded: HashSet<&str> = excluded_entity_ids.iter().map(String::as_str).collect();
        self.with_conn(|conn| active_blob_hashes_conn(conn, &excluded))
    }

    /// 事务内逐个复核仍无树挂载和关系引用后再删实体，依赖外键 `ON DELETE CASCADE` 自动清掉对应版本、线索与 AI 记录。
    pub fn delete_entities_by_ids(&self, entity_ids: &[String]) -> Result<usize> {
        if entity_ids.is_empty() {
            return Ok(0);
        }
        self.with_tx(|tx| {
            let mut deleted = 0usize;
            for id in entity_ids {
                let referenced: i64 = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM tree_entries WHERE entity_id = ?1)
                         OR EXISTS(SELECT 1 FROM entity_relations WHERE parent_id = ?1 OR child_id = ?1)",
                    params![id], |r| r.get(0))?;
                if referenced == 0 {
                    deleted += tx.execute("DELETE FROM entities WHERE id = ?1", params![id])?;
                }
            }
            Ok(deleted)
        })
    }

    pub fn prune_orphan_entities(&self, grace: Duration, dry_run: bool) -> Result<OrphanGcReport> {
        let now = Utc::now();
        let (total_orphans, eligible) = self.list_eligible_orphan_entities(grace, now)?;
        let pruned_entities = if dry_run {
            0
        } else {
            self.delete_entities_by_ids(&eligible)?
        };
        Ok(OrphanGcReport {
            total_orphans,
            eligible_orphans: eligible.len(),
            pruned_entities,
        })
    }

    /// 找出当前实体和历史版本都不再引用的 Blob，供 GC 核对磁盘上的文件。
    pub(crate) fn list_unreferenced_blobs(&self) -> Result<Vec<BlobHash>> {
        self.with_conn(|conn| {
            let hashes: Vec<String> = query_all(
                conn,
                "SELECT b.hash FROM blobs b
                 WHERE NOT EXISTS (SELECT 1 FROM entities WHERE blob_hash = b.hash)
                   AND NOT EXISTS (SELECT 1 FROM entity_versions WHERE blob_hash = b.hash)",
                [],
                |r| r.get(0),
            )?;
            hashes
                .iter()
                .map(|h| parse_blob_hash_str(h, "blobs.hash"))
                .collect()
        })
    }

    /// GC 物理删盘后在 SQLite 销账：复核确实不被当前实体或任何历史版本引用才删 `blobs`，并靠外键级联清掉 `mirror_state`。
    pub fn delete_unreferenced_blobs(&self, hashes: &[BlobHash]) -> Result<usize> {
        if hashes.is_empty() {
            return Ok(0);
        }
        self.with_tx(|tx| {
            let mut deleted = 0usize;
            for hash in hashes {
                let referenced: i64 = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM entities WHERE blob_hash = ?1)
                         OR EXISTS(SELECT 1 FROM entity_versions WHERE blob_hash = ?1)",
                    params![hash.as_str()],
                    |r| r.get(0),
                )?;
                if referenced == 0 {
                    deleted +=
                        tx.execute("DELETE FROM blobs WHERE hash = ?1", params![hash.as_str()])?;
                }
            }
            Ok(deleted)
        })
    }
}

pub(super) fn list_entity_versions_conn(
    conn: &Connection,
    entity_id: &str,
) -> Result<Vec<EntityVersionRecord>> {
    let raw: Vec<RawVersion> = query_all(
        conn,
        "SELECT entity_id, version, blob_hash, created_at FROM entity_versions
                 WHERE entity_id = ?1 ORDER BY version",
        params![entity_id],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )?;
    raw.into_iter()
        .map(|(entity_id, version, blob_hash, created_at)| {
            Ok(EntityVersionRecord {
                entity_id,
                version,
                blob_hash: parse_blob_hash_str(&blob_hash, "entity_versions.blob_hash")?,
                created_at: parse_ts(&created_at)?,
            })
        })
        .collect()
}

pub(super) fn list_ingest_clues_conn(
    conn: &Connection,
    entity_id: &str,
) -> Result<Vec<IngestClueRecord>> {
    let raw: Vec<RawClue> = query_all(
        conn,
        "SELECT id, entity_id, source_host, orig_path, mtime, ingested_at
                 FROM ingest_clues WHERE entity_id = ?1 ORDER BY ingested_at, id",
        params![entity_id],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        },
    )?;
    raw.into_iter()
        .map(
            |(id, entity_id, source_host, orig_path, mtime, ingested_at)| {
                Ok(IngestClueRecord {
                    id,
                    entity_id,
                    source_host,
                    orig_path,
                    mtime: parse_ts(&mtime)?,
                    ingested_at: parse_ts(&ingested_at)?,
                })
            },
        )
        .collect()
}
