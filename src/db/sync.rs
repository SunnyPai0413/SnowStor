//! 单事务增量快照和双向合库。所有序号只在本库有意义。
use super::entities::{
    list_entity_versions_conn, list_ingest_clues_conn, trees_mounting_entity_tx,
};
use super::trees::{
    detach, find_tree_id, has_children, merge_tombstone_tx, mounted, strict_ancestors,
    write_entry_tx, Mount,
};
use super::*;
use crate::model::{validate_virtual_path, HashAlgorithm};
use crate::sync::{
    conflict_path, deterministic_conflict_uuid, Branch, Bundle, Entry, SyncRecord, Tombstone,
};
use crate::warn_log;
use anyhow::ensure;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

fn branch(conn: &Connection, id: &str) -> Result<Option<Branch>> {
    let Some((e, peer_meta, peer_ai, peer_vector)) = query_opt(
        conn,
        "SELECT id,kind,blob_hash,meta_json,created_at,updated_at,peer_meta,peer_ai,peer_vector
         FROM entities WHERE id=?1",
        [id],
        |r| Ok((decode_entity_row(r, 0)?, r.get(6)?, r.get(7)?, r.get(8)?)),
    )?
    else {
        return Ok(None);
    };
    let b = Branch {
        id: e.id,
        kind: e.kind,
        blob_hash: e.blob_hash,
        meta: e.meta,
        created_at: e.created_at,
        updated_at: e.updated_at,
        versions: list_entity_versions_conn(conn, id)?,
        peer_meta,
        peer_ai,
        peer_vector,
        semantic: ai::get_ai_semantics_conn(conn, id)?,
        embedding: ai::get_ai_embedding_conn(conn, id)?,
        supplements: query_all(
            conn,
            "SELECT data_json FROM entity_supplements WHERE entity_id=?1 ORDER BY digest",
            [id],
            |r| Ok(r.get(0)?),
        )?,
    };
    b.validate()?;
    Ok(Some(b))
}

impl MetaDb {
    pub(crate) fn export_sync_snapshot(
        &self,
        source: &str,
        after: Option<i64>,
        after_store: Option<&str>,
        mut emit: impl FnMut(SyncRecord) -> Result<()>,
    ) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let seq = current_sync_seq_conn(&tx)?;
        let after = if after_store.is_some_and(|id| id != source) || after.is_some_and(|n| n > seq)
        {
            warn_log("peer identity changed or sequence regressed; exporting a full snapshot");
            None
        } else {
            after
        };
        emit(SyncRecord::Header {
            schema_version: LATEST_SCHEMA_VERSION,
            source_store_id: source.to_owned(),
            export_seq: seq,
        })?;
        let mut records = 0;
        if after.is_none_or(|n| n < seq) {
            export_rows(&tx, after.unwrap_or(-1), |row| {
                records += 1;
                emit(row)
            })?;
        }
        tx.commit()?;
        emit(SyncRecord::Footer { records })
    }

    pub(crate) fn apply_sync_bundle(&self, bundle: &mut Bundle) -> Result<BTreeSet<String>> {
        self.with_tx(|tx| merge_snapshot(tx, bundle))
    }
}

fn merge_snapshot(tx: &Transaction<'_>, bundle: &mut Bundle) -> Result<BTreeSet<String>> {
    let now = now_rfc3339();
    let mut refresh = BTreeSet::new();
    for t in &bundle.tombstones {
        merge_tombstone_tx(tx, t)?;
        if let Some(tree) = find_tree_id(tx, &t.tree_name)? {
            refresh.insert(t.tree_name.clone());
            if let Some(old) = mounted(tx, tree, &t.virtual_path)? {
                if deleted(tx, &t.tree_name, &t.virtual_path, old.at)? {
                    if let Some(id) = &old.id {
                        protect_removed(tx, id, &t.tree_name, &t.virtual_path, None)?;
                    }
                    detach(tx, tree, &t.virtual_path, old.id.as_deref(), &now)?;
                }
            }
        }
    }
    business::merge_deletions(tx, &bundle.deletions, &mut refresh)?;
    for (hash, &size) in &bundle.blobs {
        ensure_blob_tx(tx, hash, size, &now)?;
    }
    normalize_collisions(tx, bundle)?;
    let mut forks = Vec::new();
    for remote in bundle.entities.values() {
        let local = branch(tx, &remote.id)?;
        if let Some(fork) = merge_branch(tx, local.as_ref(), remote)? {
            // 关系没有版本号。保留分叉一侧可见的原始端点，避免推断它属于哪条历史。
            let local;
            let edges = if fork.remote_lost {
                &bundle.relations
            } else {
                local = business::local_edges(tx, &fork.original)?;
                &local
            };
            for edge in edges
                .iter()
                .filter(|r| r.parent_id == fork.original || r.child_id == fork.original)
            {
                business::supplement(
                    tx,
                    &fork.id,
                    &json!({"original":fork.original,"unassigned_relation":edge}).to_string(),
                )?;
            }
            forks.push(fork);
        }
        business::merge_ai(tx, local.as_ref(), remote)?;
        // 幂等重放同样要刷新，修复上次提交后投影失败的本地其他树。
        refresh.extend(trees_mounting_entity_tx(tx, &remote.id)?);
    }
    merge_clues(tx, bundle, &forks)?;
    business::merge_relations(tx, &bundle.relations)?;

    // 只检查一次路径墓碑。按树归集仍有效的挂载，同一棵树内父路径自然排在子路径之前。
    let mut incoming: BTreeMap<&str, BTreeMap<&str, &Entry>> = BTreeMap::new();
    for e in &bundle.entries {
        if !deleted(tx, &e.tree_name, &e.virtual_path, e.updated_at)? {
            incoming
                .entry(&e.tree_name)
                .or_default()
                .insert(&e.virtual_path, e);
        } else if let Some(id) = &e.entity_id {
            protect_removed(
                tx,
                id,
                &e.tree_name,
                &e.virtual_path,
                Some(&bundle.entities[id]),
            )?;
        }
    }
    let empty = BTreeMap::new();
    for (name, &created) in &bundle.trees {
        refresh.insert(name.clone());
        let entries = incoming.get(name.as_str()).unwrap_or(&empty);
        let old: Option<(i64, DateTime<Utc>)> = query_opt(
            tx,
            "SELECT id,created_at FROM trees WHERE name=?1",
            [name],
            |r| Ok((r.get(0)?, timestamp(r, 1)?)),
        )?;
        let id = if let Some((id, previous)) = old {
            if created > previous {
                tx.execute(
                    "UPDATE trees SET created_at=?1,sync_seq=?2 WHERE id=?3",
                    params![format_ts(created), next_sync_seq_tx(tx)?, id],
                )?;
            }
            id
        } else {
            if business::tree_deleted(tx, name, created)? {
                if entries.is_empty() {
                    continue;
                }
                warn_log(&format!(
                    "preserving concurrent mounts in deleted tree {name}"
                ));
            }
            tx.execute(
                "INSERT INTO trees(name,created_at,sync_seq) VALUES (?1,?2,?3)",
                params![name, format_ts(created), next_sync_seq_tx(tx)?],
            )?;
            tx.last_insert_rowid()
        };
        let tree = TreeMerge {
            tx,
            id,
            name,
            now: &now,
            incoming: entries,
        };
        for e in entries.values() {
            tree.merge_entry(e, e.entity_id.as_ref().map(|id| bundle.entities[id].kind))?;
        }
    }
    for fork in forks {
        let mounts: Vec<(i64, String, String)> = query_all(
            tx,
            "SELECT t.id,t.name,te.virtual_path FROM tree_entries te
             JOIN trees t ON t.id=te.tree_id WHERE te.entity_id=?1",
            [&fork.original],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        for (id, name, path) in mounts {
            TreeMerge {
                tx,
                id,
                name: &name,
                now: &now,
                incoming: incoming.get(name.as_str()).unwrap_or(&empty),
            }
            .place_conflict(&path, &fork.tag, &fork.id, fork.at)?;
            refresh.insert(name);
        }
    }
    Ok(refresh)
}

fn preserve_path(
    tx: &Transaction<'_>,
    id: &str,
    tree: &str,
    path: &str,
    reason: &str,
) -> Result<()> {
    warn_log(&format!("{reason}: {tree}/{path}, retained entity {id}"));
    business::supplement(
        tx,
        id,
        &json!({"tree":tree,"virtual_path":path,"reason":reason}).to_string(),
    )
}

// 只比较本次被墓碑挡住的挂载。重放旧包时必须看包内的头，不能取后来更新过的本地头。
fn protect_removed(
    tx: &Transaction<'_>,
    id: &str,
    tree: &str,
    path: &str,
    incoming: Option<&Branch>,
) -> Result<()> {
    let (removed, version, hash): (Option<String>, Option<i64>, Option<String>) = tx.query_row(
        "SELECT removed_id,removed_version,removed_hash FROM recyclebin WHERE tree_name=?1 AND virtual_path=?2",
        params![tree, path], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    if removed.as_deref() != Some(id) {
        return preserve_path(tx, id, tree, path, "delete vs different or unknown entity");
    }
    let head: Option<(i64,String)> = match incoming {
        Some(b) => b.versions.last().map(|v|(v.version,v.blob_hash.to_string())),
        None => query_opt(tx,
            "SELECT version,blob_hash FROM entity_versions WHERE entity_id=?1 ORDER BY version DESC LIMIT 1",
            [id], |r| Ok((r.get(0)?,r.get(1)?)))?,
    };
    if let Some((n, h)) = head {
        if Some(n) > version || (Some(n) == version && Some(h) != hash) {
            preserve_path(tx, id, tree, path, "delete vs edit")?;
        }
    }
    Ok(())
}

fn export_rows(
    conn: &Connection,
    after: i64,
    mut emit: impl FnMut(SyncRecord) -> Result<()>,
) -> Result<()> {
    let mut names = BTreeMap::new();
    let mut ids = BTreeSet::new();
    let mut hashes = BTreeSet::new();
    // 两条索引路径分别捕获重挂和实体内容变更。不能把序号条件继续下推到历史记录。
    let mut stmt = conn.prepare(
        "SELECT t.name, te.virtual_path, te.entity_id, te.updated_at, t.created_at
         FROM tree_entries te JOIN trees t ON t.id=te.tree_id
         WHERE te.rowid IN (
            SELECT rowid FROM tree_entries WHERE sync_seq > ?1
            UNION SELECT rowid FROM tree_entries WHERE entity_id IN
                (SELECT id FROM entities WHERE sync_seq > ?1)
         )",
    )?;
    let mut rows = stmt.query([after])?;
    while let Some(r) = rows.next()? {
        let tree_name: String = r.get(0)?;
        if !names.contains_key(&tree_name) {
            names.insert(tree_name.clone(), timestamp(r, 4)?);
        }
        let entity_id: Option<String> = r.get(2)?;
        if let Some(id) = &entity_id {
            ids.insert(id.clone());
        }
        emit(SyncRecord::Entry(Entry {
            tree_name,
            virtual_path: r.get(1)?,
            entity_id,
            updated_at: timestamp(r, 3)?,
        }))?;
    }
    names.extend(query_all(
        conn,
        "SELECT name,created_at FROM trees WHERE sync_seq>?1",
        [after],
        |r| Ok((r.get::<_, String>(0)?, timestamp(r, 1)?)),
    )?);
    for (name, created_at) in names {
        emit(SyncRecord::Tree { name, created_at })?;
    }
    ids.extend(query_all(
        conn,
        "SELECT id FROM entities WHERE sync_seq>?1",
        [after],
        |r| Ok(r.get::<_, String>(0)?),
    )?);
    business::export(conn, after, &mut ids, &mut emit)?;
    for id in ids {
        let b = branch(conn, &id)?.ok_or_else(|| anyhow!("missing mounted entity {id}"))?;
        hashes.extend(b.versions.iter().map(|v| v.blob_hash.clone()));
        emit(SyncRecord::Entity(Box::new(b)))?;
        for c in list_ingest_clues_conn(conn, &id)? {
            emit(SyncRecord::Clue(c))?;
        }
    }
    hashes.extend(query_all(
        conn,
        "SELECT hash FROM blobs WHERE sync_seq>?1",
        [after],
        |r| BlobHash::parse(r.get_ref(0)?.as_str()?),
    )?);
    let mut sizes = conn.prepare("SELECT size FROM blobs WHERE hash=?1")?;
    for hash in hashes {
        ensure!(
            hash.algorithm() == HashAlgorithm::Sha256,
            "unsupported hash {hash}"
        );
        let size = sizes.query_row([hash.as_str()], |r| r.get(0))?;
        emit(SyncRecord::Blob {
            hash,
            size: size_from_i64(size)?,
        })?;
    }
    let mut stmt=conn.prepare(
        "SELECT tree_name,virtual_path,deleted_at,source_store_id,removed_id,removed_version,removed_hash
         FROM recyclebin WHERE sync_seq>?1",
    )?;
    let mut rows = stmt.query([after])?;
    while let Some(r) = rows.next()? {
        emit(SyncRecord::Recyclebin(Tombstone {
            tree_name: r.get(0)?,
            virtual_path: r.get(1)?,
            deleted_at: timestamp(r, 2)?,
            source_store_id: r.get(3)?,
            removed_id: r.get(4)?,
            removed_version: r.get(5)?,
            removed_hash: r.get(6)?,
        }))?;
    }
    Ok(())
}

// 同一历史只比较元数据。若两条分支最终又写回相同内容且所有头字段相同，
// 用历史哈希序列作最后的确定性裁决，避免两端都保留自己的分支。
type HeadKey<'a> = (DateTime<Utc>, DateTime<Utc>, Option<&'a BlobHash>, String);
fn head_key(b: &Branch) -> Result<HeadKey<'_>> {
    Ok((
        parse_ts(&b.meta.mtime)?,
        b.updated_at,
        b.blob_hash.as_ref(),
        b.meta.to_json()?,
    ))
}

fn common_prefix(a: &Branch, b: &Branch) -> usize {
    a.versions
        .iter()
        .zip(&b.versions)
        .take_while(|(l, r)| l.blob_hash == r.blob_hash)
        .count()
}

fn metadata(b: &Branch) -> serde_json::Value {
    json!({"meta":b.meta,"updated_at":b.updated_at,"blob":b.blob_hash})
}

fn write_branch(tx: &Transaction<'_>, id: &str, b: &Branch, prefix: usize) -> Result<()> {
    tx.execute(
        "INSERT INTO entities(id,kind,blob_hash,meta_json,created_at,updated_at,sync_seq,peer_meta)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT(id) DO UPDATE SET
        blob_hash=excluded.blob_hash,meta_json=excluded.meta_json,created_at=excluded.created_at,
        updated_at=excluded.updated_at,sync_seq=excluded.sync_seq,peer_meta=excluded.peer_meta",
        params![
            id,
            b.kind.as_str(),
            b.blob_hash.as_ref().map(BlobHash::as_str),
            b.meta.to_json()?,
            format_ts(b.created_at),
            format_ts(b.updated_at),
            next_sync_seq_tx(tx)?,
            business::fingerprint(&metadata(b))
        ],
    )?;
    tx.execute(
        "DELETE FROM entity_versions WHERE entity_id=?1 AND version>?2",
        params![id, prefix],
    )?;
    for v in &b.versions[prefix..] {
        tx.execute(
            "INSERT INTO entity_versions(entity_id,version,blob_hash,created_at)
             VALUES (?1,?2,?3,?4)",
            params![id, v.version, v.blob_hash.as_str(), format_ts(v.created_at)],
        )?;
    }
    Ok(())
}

// 同一 ID 的不同类型按类型名排序。只在确实撞号时搬移引用。
fn normalize_collisions(tx: &Transaction<'_>, bundle: &mut Bundle) -> Result<()> {
    let mut redirects = BTreeMap::new();
    let mut kind = tx.prepare_cached("SELECT kind FROM entities WHERE id=?1 AND kind<>?2")?;
    for (id, b) in &bundle.entities {
        let remote = b.kind.as_str();
        let Some(local) = kind
            .query_row(params![id, remote], |r| r.get::<_, String>(0))
            .optional()?
        else {
            continue;
        };
        let other = local.as_str().max(remote);
        let mut alias =
            crate::sync::derived_uuid(&serde_json::to_vec(&("kind collision", id, other))?);
        // 重放时允许复用已接收的同类型副本。
        let incoming = remote == other;
        while (incoming && bundle.entities.contains_key(&alias))
            || if incoming {
                kind.exists(params![alias, other])?
            } else {
                entity_exists_conn(tx, &alias)?
            }
        {
            alias = crate::sync::derived_uuid(alias.as_bytes());
        }
        warn_log(&format!("entity collision {id}, keeping alternate {alias}"));
        if incoming {
            redirects.insert(id.clone(), alias);
            continue;
        }
        tx.execute_batch("PRAGMA defer_foreign_keys=ON")?;
        let seq = next_sync_seq_tx(tx)?;
        tx.execute(
            "UPDATE entities SET id=?1,sync_seq=?2 WHERE id=?3",
            params![alias, seq, id],
        )?;
        for table in [
            "entity_versions",
            "ingest_clues",
            "entity_supplements",
            "ai_semantics",
            "ai_semantics_embeddings",
        ] {
            tx.execute(
                &format!("UPDATE {table} SET entity_id=?1 WHERE entity_id=?2"),
                params![alias, id],
            )?;
        }
        business::supplement(tx, &alias, &json!({"collision_with":id}).to_string())?;
        for (table, col) in [
            ("tree_entries", "entity_id"),
            ("entity_relations", "parent_id"),
            ("entity_relations", "child_id"),
        ] {
            tx.execute(
                &format!("UPDATE {table} SET {col}=?1,sync_seq=?2 WHERE {col}=?3"),
                params![alias, seq, id],
            )?;
        }
    }
    if redirects.is_empty() {
        return Ok(());
    }
    for (id, alias) in &redirects {
        let mut b = bundle.entities.remove(id).expect("redirected branch");
        b.id.clone_from(alias);
        b.supplements.push(json!({"collision_with":id}).to_string());
        for v in &mut b.versions {
            v.entity_id.clone_from(alias);
        }
        if let Some(s) = &mut b.semantic {
            s.entity_id.clone_from(alias);
        }
        if let Some(v) = &mut b.embedding {
            v.entity_id.clone_from(alias);
        }
        bundle.entities.insert(alias.clone(), b);
    }
    let redirect = |id: &mut String| {
        if let Some(new) = redirects.get(id) {
            id.clone_from(new);
        }
    };
    for c in &mut bundle.clues {
        redirect(&mut c.entity_id);
    }
    for e in &mut bundle.entries {
        if let Some(id) = &mut e.entity_id {
            redirect(id);
        }
    }
    for r in &mut bundle.relations {
        redirect(&mut r.parent_id);
        redirect(&mut r.child_id);
    }
    Ok(())
}

struct Fork {
    original: String,
    id: String,
    tag: String,
    at: DateTime<Utc>,
    prefix: usize,
    remote_lost: bool,
}

fn align_prefix(
    tx: &Transaction<'_>,
    id: &str,
    local: &Branch,
    remote: &Branch,
    p: usize,
) -> Result<()> {
    let mut changed = false;
    for (l, r) in local.versions.iter().zip(&remote.versions).take(p) {
        if r.created_at < l.created_at {
            changed |= tx.execute(
                "UPDATE entity_versions SET created_at=?1 WHERE entity_id=?2 AND version=?3 AND created_at>?1",
                params![format_ts(r.created_at), id, l.version],
            )? > 0;
        }
    }
    if changed {
        mark_entity_tx(tx, id)?;
    }
    Ok(())
}

fn merge_branch(
    tx: &Transaction<'_>,
    local: Option<&Branch>,
    remote: &Branch,
) -> Result<Option<Fork>> {
    let id = &remote.id;
    let Some(local) = local else {
        write_branch(tx, id, remote, 0)?;
        return Ok(None);
    };
    ensure!(
        local.kind == remote.kind,
        "invalid derived entity kind: {id}"
    );
    let p = common_prefix(local, remote);
    let (l, r) = (local.versions.len(), remote.versions.len());
    align_prefix(tx, id, local, remote, p)?;
    if p == l.min(r) {
        // 修改元数据可以把文件 mtime 调早，按实体更新时间选择同一版本的元数据。
        let newer = l < r
            || (l == r
                && (remote.updated_at, head_key(remote)?) > (local.updated_at, head_key(local)?));
        if l == r && local.meta != remote.meta {
            business::preserve_unseen(
                tx,
                id,
                &metadata(if newer { local } else { remote }),
                local.peer_meta.iter().chain(&remote.peer_meta),
            )?;
        }
        if newer {
            write_branch(tx, id, remote, p)?;
        }
        return Ok(None);
    }
    let order = head_key(remote)?.cmp(&head_key(local)?).then_with(|| {
        remote
            .versions
            .iter()
            .map(|v| &v.blob_hash)
            .cmp(local.versions.iter().map(|v| &v.blob_hash))
    });
    let loser = if order.is_gt() {
        write_branch(tx, id, remote, p)?;
        local
    } else {
        remote
    };
    let hash = &loser.versions[p].blob_hash;
    let mut cid = deterministic_conflict_uuid(id, p as i64 + 1, hash);
    loop {
        let Some(existing) = branch(tx, &cid)? else {
            write_branch(tx, &cid, loser, 0)?;
            break;
        };
        let shared = common_prefix(&existing, loser);
        let n = existing.versions.len();
        let m = loser.versions.len();
        if existing.kind == loser.kind && shared > p && shared == n.min(m) {
            align_prefix(tx, &cid, &existing, loser, shared)?;
            if m > n || (m == n && head_key(loser)? > head_key(&existing)?) {
                write_branch(tx, &cid, loser, shared)?;
            }
            break;
        }
        warn_log(&format!(
            "fork entity {cid} occupied, deriving alternate for {id}"
        ));
        cid = crate::sync::derived_uuid(cid.as_bytes());
    }
    // 两份完整历史共用的前缀都要采用较早的版本时间。
    align_prefix(
        tx,
        &cid,
        loser,
        if order.is_gt() { remote } else { local },
        p,
    )?;
    warn_log(&format!(
        "entity {id} fork at version {}, retained {cid}",
        p + 1
    ));
    business::supplement(
        tx,
        &cid,
        &json!({
            "original":id, "fork_version":p+1,
            "semantic":loser.semantic, "embedding":loser.embedding
        })
        .to_string(),
    )?;
    Ok(Some(Fork {
        original: id.clone(),
        id: cid,
        tag: hash.hex()[..8].into(),
        at: loser.updated_at,
        prefix: p,
        remote_lost: !order.is_gt(),
    }))
}

fn merge_clues(tx: &Transaction<'_>, bundle: &Bundle, forks: &[Fork]) -> Result<()> {
    let mut redirects = BTreeMap::new();
    for fork in forks {
        if fork.remote_lost {
            redirects.insert(&fork.original, fork);
        } else {
            for clue in list_ingest_clues_conn(tx, &fork.original)? {
                if clue.version.is_some_and(|v| v > fork.prefix as i64) {
                    tx.execute(
                        "UPDATE ingest_clues SET entity_id=?1 WHERE id=?2",
                        params![fork.id, clue.id],
                    )?;
                    mark_entity_tx(tx, &fork.id)?;
                } else if clue.version.is_none() && !bundle.clues.iter().any(|c| c.id == clue.id) {
                    business::supplement(
                        tx,
                        &fork.id,
                        &json!({"unassigned_clue":clue}).to_string(),
                    )?;
                    tx.execute("DELETE FROM ingest_clues WHERE id=?1", [&clue.id])?;
                }
            }
        }
    }
    for c in &bundle.clues {
        let mut owner = &c.entity_id;
        if let Some(fork) = redirects.get(owner) {
            if c.version.is_some_and(|v| v > fork.prefix as i64) {
                owner = &fork.id;
            } else if c.version.is_none() {
                business::supplement(tx, &fork.id, &json!({"unassigned_clue":c}).to_string())?;
                continue;
            }
        }
        let values = params![
            c.id,
            owner,
            c.source_host,
            c.orig_path,
            format_ts(c.mtime),
            format_ts(c.ingested_at),
            c.version
        ];
        let added = tx.execute(
            "INSERT INTO ingest_clues(id,entity_id,source_host,orig_path,mtime,ingested_at,version)
             VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(id) DO NOTHING",
            values,
        )?;
        if added > 0 {
            mark_entity_tx(tx, owner)?;
        } else {
            let same = tx
                .prepare_cached(
                    "SELECT 1 FROM ingest_clues WHERE id=?1 AND entity_id=?2 AND source_host=?3
                 AND orig_path=?4 AND mtime=?5 AND ingested_at=?6 AND version IS ?7",
                )?
                .exists(values)?;
            if !same {
                business::supplement(tx, owner, &json!({"unassigned_clue":c}).to_string())?;
            }
        }
    }
    Ok(())
}

fn deleted(tx: &Transaction<'_>, tree: &str, path: &str, at: DateTime<Utc>) -> Result<bool> {
    Ok(query_opt(
        tx,
        "SELECT deleted_at FROM recyclebin WHERE tree_name=?1 AND virtual_path=?2",
        params![tree, path],
        |r| timestamp(r, 0),
    )?
    .is_some_and(|t| t >= at))
}

impl Mount {
    fn key(&self) -> (DateTime<Utc>, Option<&str>) {
        (self.at, self.id.as_deref())
    }

    fn conflict(&self) -> (&str, String) {
        let id = self.id.as_deref().expect("file has entity");
        (id, id.chars().take(8).collect())
    }
}

struct TreeMerge<'a> {
    tx: &'a Transaction<'a>,
    id: i64,
    name: &'a str,
    now: &'a str,
    incoming: &'a BTreeMap<&'a str, &'a Entry>,
}

impl TreeMerge<'_> {
    fn write(&self, path: &str, id: Option<&str>, at: DateTime<Utc>) -> Result<()> {
        write_entry_tx(self.tx, self.id, path, id, &format_ts(at), self.now)
    }

    fn place_conflict(&self, path: &str, tag: &str, id: &str, at: DateTime<Utc>) -> Result<()> {
        warn_log(&format!(
            "path conflict {}/{path}, preserving {id}",
            self.name
        ));
        let fallback = crate::sync::derived_uuid(&serde_json::to_vec(&(self.name, path, id, tag))?);
        for suffix in [tag, &fallback] {
            let target = conflict_path(path, suffix);
            validate_virtual_path(&target)?;
            if deleted(self.tx, self.name, &target, at)? {
                return protect_removed(self.tx, id, self.name, &target, None);
            }
            if target
                .rsplit('/')
                .next()
                .is_some_and(|name| name.len() > 255)
            {
                continue;
            }
            let lower = format!("{target}/");
            let upper = format!("{target}0");
            let occupied = self
                .incoming
                .range(lower.as_str()..upper.as_str())
                .next()
                .is_some()
                || self
                    .incoming
                    .get(target.as_str())
                    .is_some_and(|other| other.entity_id.as_deref() != Some(id))
                || has_children(self.tx, self.id, &target)?;
            let old = mounted(self.tx, self.id, &target)?;
            if occupied || old.as_ref().is_some_and(|m| m.id.as_deref() != Some(id)) {
                warn_log(&format!(
                    "conflict name {target} occupied, preserving {id} separately"
                ));
                continue;
            }
            if old.is_some() {
                return Ok(());
            }
            return self.write(&target, Some(id), at);
        }
        preserve_path(self.tx, id, self.name, path, "conflict name unavailable")
    }

    fn move_aside(&self, path: &str, m: &Mount) -> Result<()> {
        let (id, tag) = m.conflict();
        self.place_conflict(path, &tag, id, m.at)
    }

    fn merge_entry(&self, e: &Entry, kind: Option<EntityKind>) -> Result<()> {
        let path = &e.virtual_path;
        for ancestor in strict_ancestors(path) {
            if let Some(old) = mounted(self.tx, self.id, ancestor)? {
                if old.is_leaf() {
                    self.move_aside(ancestor, &old)?;
                    detach(self.tx, self.id, ancestor, old.id.as_deref(), self.now)?;
                }
            }
        }
        let remote = Mount {
            id: e.entity_id.clone(),
            at: e.updated_at,
            kind,
        };
        if remote.is_leaf() && has_children(self.tx, self.id, path)? {
            return self.move_aside(path, &remote);
        }
        if let Some(local) = mounted(self.tx, self.id, path)? {
            if local.id == remote.id {
                if local.at >= remote.at {
                    return Ok(());
                }
            } else if remote.is_leaf() && (!local.is_leaf() || local.key() > remote.key()) {
                return self.move_aside(path, &remote);
            } else if local.is_leaf() {
                self.move_aside(path, &local)?;
            } else if remote.id.is_none() || (local.id.is_some() && local.key() > remote.key()) {
                if let Some(id) = &remote.id {
                    preserve_path(self.tx, id, self.name, path, "directory conflict")?;
                }
                return Ok(());
            } else if let Some(id) = &local.id {
                preserve_path(self.tx, id, self.name, path, "directory conflict")?;
            }
        }
        self.write(path, remote.id.as_deref(), remote.at)
    }
}
