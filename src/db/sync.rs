//! 单事务增量快照和双向合库。所有序号只在本库有意义。
use super::entities::{
    list_entity_versions_conn, list_ingest_clues_conn, trees_mounting_entity_tx,
};
use super::trees::{find_tree_id, merge_tombstone_tx, strict_ancestors, write_entry_tx};
use super::*;
use crate::model::{validate_virtual_path, HashAlgorithm};
use crate::sync::{
    conflict_path, deterministic_conflict_uuid, Branch, Bundle, Entry, SyncRecord, Tombstone,
};
use anyhow::ensure;
use std::collections::{BTreeMap, BTreeSet};

fn branch(conn: &Connection, id: &str) -> Result<Option<Branch>> {
    let Some(e) = get_entity_conn(conn, id)? else {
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
    };
    b.validate()?;
    Ok(Some(b))
}

impl MetaDb {
    pub(crate) fn export_sync_snapshot(
        &self,
        source: &str,
        after: Option<i64>,
        trees: &[String],
        mut emit: impl FnMut(SyncRecord) -> Result<()>,
    ) -> Result<()> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        let seq = current_sync_seq_conn(&tx)?;
        emit(SyncRecord::Header {
            schema_version: LATEST_SCHEMA_VERSION,
            source_store_id: source.to_owned(),
            export_seq: seq,
        })?;
        let mut records = 0;
        if after.is_none_or(|n| n < seq) {
            export_rows(&tx, after.unwrap_or(-1), trees, |row| {
                records += 1;
                emit(row)
            })?;
        }
        tx.commit()?;
        emit(SyncRecord::Footer { records })
    }

    pub(crate) fn apply_sync_bundle(&self, bundle: &Bundle) -> Result<BTreeSet<String>> {
        self.with_tx(|tx| merge_snapshot(tx, bundle))
    }
}

fn merge_snapshot(tx: &Transaction<'_>, bundle: &Bundle) -> Result<BTreeSet<String>> {
    let now = now_rfc3339();
    let mut refresh = BTreeSet::new();
    for t in &bundle.tombstones {
        merge_tombstone_tx(
            tx,
            &t.tree_name,
            &t.virtual_path,
            &format_ts(t.deleted_at),
            &t.source_store_id,
        )?;
        if let Some(tree) = find_tree_id(tx, &t.tree_name)? {
            refresh.insert(t.tree_name.clone());
            if let Some(old) = mounted(tx, tree, &t.virtual_path)? {
                if deleted(tx, &t.tree_name, &t.virtual_path, old.at)? {
                    detach(tx, tree, &t.virtual_path, old.id.as_deref(), &now)?;
                }
            }
        }
    }
    for (hash, &size) in &bundle.blobs {
        ensure_blob_tx(tx, hash, size, &now)?;
    }
    let mut tree_ids = BTreeMap::new();
    for (name, &created) in &bundle.trees {
        let id = match find_tree_id(tx, name)? {
            Some(id) => id,
            None => {
                tx.execute(
                    "INSERT INTO trees(name,created_at,sync_seq) VALUES (?1,?2,?3)",
                    params![name, format_ts(created), next_sync_seq_tx(tx)?],
                )?;
                tx.last_insert_rowid()
            }
        };
        tree_ids.insert(name, id);
        refresh.insert(name.clone());
    }
    let mut forks = Vec::new();
    for remote in bundle.entities.values() {
        if let Some(fork) = merge_branch(tx, remote)? {
            forks.push(fork);
        }
        // 必须在幂等重放时同样计算，修复上次提交后投影失败的本地其他树。
        refresh.extend(trees_mounting_entity_tx(tx, &remote.id)?);
    }
    let incoming = Incoming::new(bundle);
    for e in &bundle.entries {
        let tree = TreeMerge {
            tx,
            id: tree_ids[&e.tree_name],
            name: &e.tree_name,
            now: &now,
            incoming: &incoming,
        };
        tree.merge_entry(e)?;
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
            let tree = TreeMerge {
                tx,
                id,
                name: &name,
                now: &now,
                incoming: &incoming,
            };
            tree.place_conflict(&path, &fork.tag, &fork.id, fork.at)?;
            refresh.insert(name);
        }
    }
    for c in &bundle.clues {
        let added = tx.execute(
            "INSERT OR IGNORE INTO ingest_clues(id,entity_id,source_host,orig_path,mtime,ingested_at)
             VALUES (?1,?2,?3,?4,?5,?6)",
            params![c.id,c.entity_id,c.source_host,c.orig_path,format_ts(c.mtime),format_ts(c.ingested_at)],
        )?;
        if added > 0 {
            tx.execute(
                "UPDATE entities SET sync_seq=?1 WHERE id=?2",
                params![next_sync_seq_tx(tx)?, c.entity_id],
            )?;
        }
    }
    Ok(refresh)
}

fn export_rows(
    conn: &Connection,
    after: i64,
    trees: &[String],
    mut emit: impl FnMut(SyncRecord) -> Result<()>,
) -> Result<()> {
    let selected = |name: &str| trees.is_empty() || trees.iter().any(|t| t == name);
    let mut names = BTreeSet::new();
    let mut ids = BTreeSet::new();
    let mut hashes = BTreeSet::new();
    // 两条索引路径分别捕获重挂和实体内容变更。不能把序号条件继续下推到历史记录。
    let mut stmt = conn.prepare(
        "SELECT t.name, te.virtual_path, te.entity_id, te.updated_at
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
        if !selected(&tree_name) {
            continue;
        }
        names.insert(tree_name.clone());
        let entity_id: Option<String> = r.get(2)?;
        if let Some(id) = &entity_id {
            ids.insert(id.clone());
        }
        emit(SyncRecord::Entry(Entry {
            tree_name,
            virtual_path: r.get(1)?,
            entity_id,
            updated_at: parse_ts(&r.get::<_, String>(3)?)?,
        }))?;
    }
    for name in query_all(
        conn,
        "SELECT name FROM trees WHERE sync_seq>?1",
        [after],
        |r| r.get::<_, String>(0),
    )? {
        if selected(&name) {
            names.insert(name);
        }
    }
    for name in names {
        let created: String =
            conn.query_row("SELECT created_at FROM trees WHERE name=?1", [&name], |r| {
                r.get(0)
            })?;
        emit(SyncRecord::Tree {
            name,
            created_at: parse_ts(&created)?,
        })?;
    }
    for id in ids {
        let b = branch(conn, &id)?.ok_or_else(|| anyhow!("missing mounted entity {id}"))?;
        hashes.extend(b.versions.iter().map(|v| v.blob_hash.clone()));
        emit(SyncRecord::Entity(b))?;
        for c in list_ingest_clues_conn(conn, &id)? {
            emit(SyncRecord::Clue(c))?;
        }
    }
    for hash in hashes {
        ensure!(
            hash.algorithm() == HashAlgorithm::Sha256,
            "unsupported hash {hash}"
        );
        let size: i64 = conn.query_row(
            "SELECT size FROM blobs WHERE hash=?1",
            [hash.as_str()],
            |r| r.get(0),
        )?;
        emit(SyncRecord::Blob {
            hash,
            size: size_from_i64(size)?,
        })?;
    }
    let mut stmt=conn.prepare("SELECT tree_name,virtual_path,deleted_at,source_store_id FROM recyclebin WHERE sync_seq>?1")?;
    let mut rows = stmt.query([after])?;
    while let Some(r) = rows.next()? {
        let tree_name: String = r.get(0)?;
        if selected(&tree_name) {
            emit(SyncRecord::Recyclebin(Tombstone {
                tree_name,
                virtual_path: r.get(1)?,
                deleted_at: parse_ts(&r.get::<_, String>(2)?)?,
                source_store_id: r.get(3)?,
            }))?;
        }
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

fn write_branch(tx: &Transaction<'_>, id: &str, b: &Branch, prefix: usize) -> Result<()> {
    tx.execute(
        "INSERT INTO entities(id,kind,blob_hash,meta_json,created_at,updated_at,sync_seq)
        VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT(id) DO UPDATE SET
        blob_hash=excluded.blob_hash,meta_json=excluded.meta_json,created_at=excluded.created_at,
        updated_at=excluded.updated_at,sync_seq=excluded.sync_seq",
        params![
            id,
            b.kind.as_str(),
            b.blob_hash.as_ref().map(BlobHash::as_str),
            b.meta.to_json()?,
            format_ts(b.created_at),
            format_ts(b.updated_at),
            next_sync_seq_tx(tx)?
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

struct Fork {
    original: String,
    id: String,
    tag: String,
    at: DateTime<Utc>,
}

fn merge_branch(tx: &Transaction<'_>, remote: &Branch) -> Result<Option<Fork>> {
    let id = &remote.id;
    let Some(local) = branch(tx, id)? else {
        write_branch(tx, id, remote, 0)?;
        return Ok(None);
    };
    ensure!(local.kind == remote.kind, "entity kind collision: {id}");
    let p = common_prefix(&local, remote);
    let (l, r) = (local.versions.len(), remote.versions.len());
    if p == l.min(r) {
        if l < r || (l == r && head_key(remote)? > head_key(&local)?) {
            write_branch(tx, id, remote, p)?;
        }
        return Ok(None);
    }
    let order = head_key(remote)?.cmp(&head_key(&local)?).then_with(|| {
        remote
            .versions
            .iter()
            .map(|v| &v.blob_hash)
            .cmp(local.versions.iter().map(|v| &v.blob_hash))
    });
    let loser = if order.is_gt() {
        write_branch(tx, id, remote, p)?;
        &local
    } else {
        remote
    };
    let hash = &loser.versions[p].blob_hash;
    let cid = deterministic_conflict_uuid(id, p as i64 + 1, hash);
    if let Some(existing) = branch(tx, &cid)? {
        let shared = common_prefix(&existing, loser);
        let n = existing.versions.len();
        let m = loser.versions.len();
        ensure!(
            existing.kind == loser.kind && shared > p && shared == n.min(m),
            "conflict entity collision: {id} vs {cid}"
        );
        if m > n || (m == n && head_key(loser)? > head_key(&existing)?) {
            write_branch(tx, &cid, loser, shared)?;
        }
    } else {
        write_branch(tx, &cid, loser, 0)?;
    }
    Ok(Some(Fork {
        original: id.clone(),
        id: cid,
        tag: hash.hex()[..8].to_owned(),
        at: loser.updated_at,
    }))
}

fn deleted(tx: &Transaction<'_>, tree: &str, path: &str, at: DateTime<Utc>) -> Result<bool> {
    let ts: Option<String> = query_opt(
        tx,
        "SELECT deleted_at FROM recyclebin WHERE tree_name=?1 AND virtual_path=?2",
        params![tree, path],
        |r| r.get(0),
    )?;
    Ok(ts
        .as_deref()
        .map(parse_ts)
        .transpose()?
        .is_some_and(|t| t >= at))
}

fn detach(tx: &Transaction<'_>, tree: i64, path: &str, id: Option<&str>, now: &str) -> Result<()> {
    tx.execute(
        "DELETE FROM tree_entries WHERE tree_id=?1 AND virtual_path=?2",
        params![tree, path],
    )?;
    if let Some(id) = id {
        touch_entity_detached_tx(tx, id, now)?;
    }
    Ok(())
}

struct Mount {
    id: Option<String>,
    at: DateTime<Utc>,
    file: bool,
    mtime: Option<DateTime<Utc>>,
}

impl Mount {
    fn key(&self) -> (Option<DateTime<Utc>>, DateTime<Utc>, Option<&str>) {
        (self.mtime, self.at, self.id.as_deref())
    }

    fn conflict(&self) -> (&str, String) {
        let id = self.id.as_deref().expect("file has entity");
        (id, id.chars().take(8).collect())
    }
}

fn mounted(tx: &Transaction<'_>, tree: i64, path: &str) -> Result<Option<Mount>> {
    let row: Option<(Option<String>, String)> = query_opt(
        tx,
        "SELECT entity_id,updated_at FROM tree_entries WHERE tree_id=?1 AND virtual_path=?2",
        params![tree, path],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    row.map(|(id, ts)| mount(tx, id, parse_ts(&ts)?))
        .transpose()
}

fn mount(tx: &Transaction<'_>, id: Option<String>, at: DateTime<Utc>) -> Result<Mount> {
    let (file, mtime) = match &id {
        None => (false, None),
        Some(id) => {
            let entity = get_entity_conn(tx, id)?.ok_or_else(|| anyhow!("missing entity {id}"))?;
            (
                entity.kind != EntityKind::Group,
                Some(parse_ts(&entity.meta.mtime)?),
            )
        }
    };
    Ok(Mount {
        id,
        at,
        file,
        mtime,
    })
}

// 提前保留对端路径，避免先生成的冲突副本被后处理的普通条目再次改名。
struct Incoming<'a>(BTreeMap<(&'a str, &'a str), Option<&'a str>>);
impl<'a> Incoming<'a> {
    fn new(bundle: &'a Bundle) -> Self {
        Self(
            bundle
                .entries
                .iter()
                .map(|e| {
                    (
                        (e.tree_name.as_str(), e.virtual_path.as_str()),
                        e.entity_id.as_deref(),
                    )
                })
                .collect(),
        )
    }
}

struct TreeMerge<'a> {
    tx: &'a Transaction<'a>,
    id: i64,
    name: &'a str,
    now: &'a str,
    incoming: &'a Incoming<'a>,
}

impl TreeMerge<'_> {
    fn children(&self, path: &str) -> Result<bool> {
        Ok(self.tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM tree_entries WHERE tree_id=?1
            AND virtual_path>=?2 AND virtual_path<?3)",
            params![self.id, format!("{path}/"), format!("{path}0")],
            |r| r.get(0),
        )?)
    }

    fn write(&self, path: &str, id: Option<&str>, at: DateTime<Utc>) -> Result<()> {
        write_entry_tx(
            self.tx,
            self.id,
            path,
            id,
            &format_ts(at),
            next_sync_seq_tx(self.tx)?,
            self.now,
        )
    }

    fn place_conflict(&self, path: &str, tag: &str, id: &str, at: DateTime<Utc>) -> Result<()> {
        let target = conflict_path(path, tag);
        validate_virtual_path(&target)?;
        if deleted(self.tx, self.name, &target, at)? {
            return Ok(());
        }
        if let Some(other) = self.incoming.0.get(&(self.name, &target)) {
            ensure!(
                *other == Some(id),
                "conflict path collision {target}: {id} vs {other:?}"
            );
        }
        let lower = format!("{target}/");
        let upper = format!("{target}0");
        let occupied = self
            .incoming
            .0
            .range((self.name, lower.as_str())..(self.name, upper.as_str()))
            .next();
        ensure!(
            occupied.is_none() && !self.children(&target)?,
            "conflict path collision {target}: {id} vs subtree {occupied:?}"
        );
        if let Some(old) = mounted(self.tx, self.id, &target)? {
            ensure!(
                old.id.as_deref() == Some(id),
                "conflict path collision {target}: {id} vs {:?}",
                old.id
            );
            return Ok(());
        }
        self.write(&target, Some(id), at)
    }

    fn move_aside(&self, path: &str, m: &Mount) -> Result<()> {
        let (id, tag) = m.conflict();
        self.place_conflict(path, &tag, id, m.at)
    }

    fn merge_entry(&self, e: &Entry) -> Result<()> {
        let path = &e.virtual_path;
        if deleted(self.tx, self.name, path, e.updated_at)? {
            return Ok(());
        }
        for ancestor in strict_ancestors(path) {
            if let Some(old) = mounted(self.tx, self.id, ancestor)? {
                if old.file {
                    self.move_aside(ancestor, &old)?;
                    detach(self.tx, self.id, ancestor, old.id.as_deref(), self.now)?;
                }
            }
        }
        let remote = mount(self.tx, e.entity_id.clone(), e.updated_at)?;
        if remote.file && self.children(path)? {
            return self.move_aside(path, &remote);
        }
        if let Some(local) = mounted(self.tx, self.id, path)? {
            if local.id == remote.id {
                if local.at >= remote.at {
                    return Ok(());
                }
            } else if remote.file && (!local.file || local.key() > remote.key()) {
                return self.move_aside(path, &remote);
            } else if local.file {
                self.move_aside(path, &local)?;
            } else if local.key() > remote.key() {
                return Ok(());
            }
        }
        self.write(path, remote.id.as_deref(), remote.at)
    }
}
