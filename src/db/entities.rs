//! SQLite 实体、历史版本、批量入库事务、`mirror_state` 与 GC 活跃/孤儿集合查询。
//! - 管什么：把单批入库、版本追加、元数据原子 patch、孤儿筛选与 Blob 销账全部收口在事务原语里。
//! - 会改哪里：只读写 SQLite 的 `blobs`/`entities`/`entity_versions`/`tree_entries`/`ingest_clues`/`mirror_state` 表。
//! - 绝不会碰什么：绝不直接碰硬盘上的 `blobs/`、`views/` 或用户源目录。
use std::collections::{HashMap, HashSet};

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, Transaction};

use super::trees::{mounted, set_tree_entry_tx, tree_id_or_err};
use super::*;
use crate::model::{
    generate_ulid, new_entity_id, validate_tree_name, validate_virtual_path, BlobHash, EntityKind,
    EntityRecord, EntityVersionRecord, IngestBatchItem, IngestBatchResult, IngestClueRecord,
    MirrorStateInput, MirrorStateRecord, NewEntityInput, OrphanGcReport,
};

const ORPHAN: &str = "NOT EXISTS (SELECT 1 FROM entity_supplements WHERE entity_id=e.id)
    AND NOT EXISTS (SELECT 1 FROM tree_entries WHERE entity_id=e.id)
    AND NOT EXISTS (SELECT 1 FROM entity_relations WHERE parent_id=e.id OR child_id=e.id)";
const UNREFERENCED: &str = "NOT EXISTS (SELECT 1 FROM entities WHERE blob_hash=b.hash)
    AND NOT EXISTS (SELECT 1 FROM entity_versions WHERE blob_hash=b.hash)";

fn require_entity_conn(conn: &Connection, id: &str) -> Result<EntityRecord> {
    get_entity_conn(conn, id)?.ok_or_else(|| anyhow!("not found: entity {id}"))
}

fn insert_entity_tx(
    tx: &Transaction<'_>,
    id: &str,
    kind: EntityKind,
    blob: Option<&BlobHash>,
    meta: &str,
    now: &str,
) -> Result<()> {
    tx.execute(
        "INSERT INTO entities (id,kind,blob_hash,meta_json,created_at,updated_at,sync_seq)
         VALUES (?1,?2,?3,?4,?5,?5,?6)",
        params![
            id,
            kind.as_str(),
            blob.map(BlobHash::as_str),
            meta,
            now,
            next_sync_seq_tx(tx)?
        ],
    )?;
    if let Some(hash) = blob {
        append_version_tx(tx, id, hash, now)?;
    }
    Ok(())
}

// 只改元数据时保留当前 Blob 和版本号。
fn update_entity_tx(
    tx: &Transaction<'_>,
    id: &str,
    blob: Option<&BlobHash>,
    meta: &str,
    now: &str,
) -> Result<Option<i64>> {
    tx.execute(
        "UPDATE entities SET blob_hash=COALESCE(?1,blob_hash),meta_json=?2,updated_at=?3,sync_seq=?4 WHERE id=?5",
        params![blob.map(BlobHash::as_str), meta, now, next_sync_seq_tx(tx)?, id],
    )?;
    blob.map(|hash| append_version_tx(tx, id, hash, now))
        .transpose()
}

fn append_version_tx(tx: &Transaction<'_>, id: &str, hash: &BlobHash, now: &str) -> Result<i64> {
    Ok(tx.query_row(
        "INSERT INTO entity_versions(entity_id,version,blob_hash,created_at)
         SELECT ?1,COALESCE(MAX(version),0)+1,?2,?3 FROM entity_versions WHERE entity_id=?1
         RETURNING version",
        params![id, hash.as_str(), now],
        |r| r.get(0),
    )?)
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
        |r| Ok(r.get(0)?),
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
        self.with_tx(|tx| {
            let id = input.id.unwrap_or_else(new_entity_id);
            if id.trim().is_empty() {
                bail!("invalid database data: entity id must not be empty");
            }
            let blob = input.blob_hash.as_ref();
            validate_kind_blob_rule(input.kind, blob)?;
            let (_, meta) = validate_meta_json(&input.meta_json, input.kind)?;
            if let Some(hash) = blob {
                if !tx
                    .prepare_cached("SELECT 1 FROM blobs WHERE hash=?1")?
                    .exists([hash.as_str()])?
                {
                    bail!("not found: blob {hash}");
                }
            }
            insert_entity_tx(tx, &id, input.kind, blob, &meta, &now_rfc3339())?;
            require_entity_conn(tx, &id)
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
            update_entity_tx(tx, id, None, &canonical, &ts)?;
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
        self.with_tx(|tx| {
            let existing = require_entity_conn(tx, id)?;
            let mut meta = existing.meta;
            meta.mtime = mtime.unwrap_or(meta.mtime);
            meta.mode = mode.unwrap_or(meta.mode);
            meta.uid = uid.unwrap_or(meta.uid);
            meta.gid = gid.unwrap_or(meta.gid);
            meta.symlink_target = symlink_target.or(meta.symlink_target);
            let (_, canonical) = validate_meta_json(&meta.to_json()?, existing.kind)?;
            update_entity_tx(tx, id, None, &canonical, &now_rfc3339())?;
            require_entity_conn(tx, id)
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
        let ts = now_rfc3339();
        self.with_tx(|tx| {
            let existing = require_entity_conn(tx, id)?;
            validate_kind_blob_rule(existing.kind, Some(new_hash))?;
            let canonical = match meta_json {
                Some(json) => validate_meta_json(json, existing.kind)?.1,
                None => existing.meta_json,
            };
            ensure_blob_tx(tx, new_hash, new_size, &ts)?;
            let version = update_entity_tx(tx, id, Some(new_hash), &canonical, &ts)?
                .expect("a supplied blob appends a version");
            Ok((require_entity_conn(tx, id)?, version))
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
            query_opt(
                conn,
                "SELECT source_id, rel_path, size, mtime, blob_hash, updated_at
                 FROM mirror_state WHERE source_id = ?1 AND rel_path = ?2",
                params![source_id, rel_path],
                |r| {
                    Ok(MirrorStateRecord {
                        source_id: r.get(0)?,
                        rel_path: r.get(1)?,
                        size: size_from_i64(r.get(2)?)?,
                        mtime: timestamp(r, 3)?,
                        blob_hash: parse_blob_hash_str(
                            r.get_ref(4)?.as_str()?,
                            "mirror_state.blob_hash",
                        )?,
                        updated_at: timestamp(r, 5)?,
                    })
                },
            )
        })
    }

    pub fn get_mirror_tree_entry(
        &self,
        tree_name: &str,
        virtual_path: &str,
    ) -> Result<Option<(EntityKind, Option<BlobHash>, String)>> {
        validate_virtual_path(virtual_path)?;
        self.with_conn(|conn| {
            query_opt(
                conn,
                "SELECT e.kind, e.blob_hash, e.meta_json FROM tree_entries te
                 JOIN trees t ON t.id = te.tree_id JOIN entities e ON e.id = te.entity_id
                 WHERE t.name = ?1 AND te.virtual_path = ?2",
                params![tree_name, virtual_path],
                |r| {
                    let hash: Option<String> = r.get(1)?;
                    Ok((
                        r.get_ref(0)?.as_str()?.parse()?,
                        hash.as_deref().map(BlobHash::parse).transpose()?,
                        r.get(2)?,
                    ))
                },
            )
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
                        let id = tree_id_or_err(tx, &item.tree_name)?;
                        tree_ids.insert(item.tree_name.clone(), id);
                        id
                    }
                };
                match (item.kind, &item.blob_hash, item.blob_size) {
                    (EntityKind::File, Some(hash), Some(size)) => {
                        if ensure_blob_tx(tx, hash, size, &ts)? {
                            result.blobs_created += 1;
                        } else {
                            result.blobs_existing += 1;
                        }
                    }
                    (EntityKind::File, _, _) => bail!("invalid database data: file ingest item requires blob_hash and blob_size"),
                    (_, None, None) => (),
                    _ => bail!("invalid database data: non-file ingest item must not carry blob data"),
                }
                let (meta, canonical) = validate_meta_json(&item.meta_json, item.kind)?;
                let existing = mounted(tx,tree_id,&item.virtual_path)?
                    .filter(|m|m.kind==Some(item.kind)).and_then(|m|m.id);
                let blob = item.blob_hash.as_ref();
                let entity_id = if let Some(id) = existing {
                    // 原地更新内容不改变挂载时间。
                    update_entity_tx(tx, &id, blob, &canonical, &ts)?;
                    result.entities_updated += 1;
                    result.affected_trees.extend(trees_mounting_entity_tx(tx, &id)?);
                    id
                } else {
                    let id = new_entity_id();
                    insert_entity_tx(tx, &id, item.kind, blob, &canonical, &ts)?;
                    set_tree_entry_tx(tx, tree_id, &item.virtual_path, Some(&id), Some(item.kind), &ts)?;
                    result.entities_created += 1;
                    id
                };
                if blob.is_some() {
                    result.versions_appended += 1;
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
                        "INSERT INTO ingest_clues (id, entity_id, source_host, orig_path, mtime, ingested_at, version) VALUES (?1, ?2, ?3, ?4, ?5, ?6, (SELECT MAX(version) FROM entity_versions WHERE entity_id=?2))",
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
            let rows = query_all(
                conn,
                &format!(
                    "SELECT e.id, MAX(e.updated_at, COALESCE(e.detached_at, '')) FROM entities e
                          WHERE {ORPHAN} ORDER BY e.id"
                ),
                [],
                |r| Ok((r.get(0)?, timestamp(r, 1)?)),
            )?;
            let total = rows.len();
            let mut eligible = Vec::new();
            for (id, updated_at) in rows {
                if updated_at <= cutoff {
                    eligible.push(id);
                }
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

    /// 事务内逐个复核仍无树挂载、关系或待整理数据后再删实体，依赖外键 `ON DELETE CASCADE` 自动清掉对应版本、线索与 AI 记录。
    pub fn delete_entities_by_ids(&self, entity_ids: &[String]) -> Result<usize> {
        self.with_tx(|tx| {
            let mut delete = tx.prepare(&format!(
                "DELETE FROM entities AS e WHERE e.id=?1 AND {ORPHAN}"
            ))?;
            let mut deleted = 0;
            for id in entity_ids {
                deleted += delete.execute([id])?;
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
            query_all(
                conn,
                &format!("SELECT b.hash FROM blobs b WHERE {UNREFERENCED}"),
                [],
                |r| parse_blob_hash_str(r.get_ref(0)?.as_str()?, "blobs.hash"),
            )
        })
    }

    /// GC 物理删盘后在 SQLite 销账：复核确实不被当前实体或任何历史版本引用才删 `blobs`，并靠外键级联清掉 `mirror_state`。
    pub fn delete_unreferenced_blobs(&self, hashes: &[BlobHash]) -> Result<usize> {
        self.with_tx(|tx| {
            let mut delete = tx.prepare(&format!(
                "DELETE FROM blobs AS b WHERE b.hash=?1 AND {UNREFERENCED}"
            ))?;
            let mut deleted = 0;
            for hash in hashes {
                deleted += delete.execute([hash.as_str()])?;
            }
            Ok(deleted)
        })
    }
}

pub(super) fn list_entity_versions_conn(
    conn: &Connection,
    entity_id: &str,
) -> Result<Vec<EntityVersionRecord>> {
    query_all(
        conn,
        "SELECT entity_id, version, blob_hash, created_at FROM entity_versions
                 WHERE entity_id = ?1 ORDER BY version",
        params![entity_id],
        |r| {
            Ok(EntityVersionRecord {
                entity_id: r.get(0)?,
                version: r.get(1)?,
                blob_hash: parse_blob_hash_str(
                    r.get_ref(2)?.as_str()?,
                    "entity_versions.blob_hash",
                )?,
                created_at: timestamp(r, 3)?,
            })
        },
    )
}

pub(super) fn list_ingest_clues_conn(
    conn: &Connection,
    entity_id: &str,
) -> Result<Vec<IngestClueRecord>> {
    query_all(
        conn,
        "SELECT id, entity_id, source_host, orig_path, mtime, ingested_at, version
                 FROM ingest_clues WHERE entity_id = ?1 ORDER BY ingested_at, id",
        params![entity_id],
        |r| {
            Ok(IngestClueRecord {
                id: r.get(0)?,
                entity_id: r.get(1)?,
                source_host: r.get(2)?,
                orig_path: r.get(3)?,
                mtime: timestamp(r, 4)?,
                ingested_at: timestamp(r, 5)?,
                version: r.get(6)?,
            })
        },
    )
}
