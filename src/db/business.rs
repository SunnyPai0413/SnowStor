//! 树、关系和 AI 的显式业务删除。物理 GC 不经过这些入口。
use super::*;
use crate::sync::{Branch, Deletion, Relation, SyncRecord};
use crate::warn_log;
use serde_json::json;
use std::collections::BTreeSet;

pub(super) fn record_delete(
    tx: &Transaction<'_>,
    kind: &str,
    first: &str,
    second: &str,
    observed: Vec<String>,
) -> Result<()> {
    merge_marker(
        tx,
        &Deletion {
            kind: kind.into(),
            first_id: first.into(),
            second_id: second.into(),
            observed,
            deleted_at: Utc::now(),
        },
    )?;
    Ok(())
}

fn read_deletion(r: &rusqlite::Row<'_>) -> Result<Deletion> {
    Ok(Deletion {
        kind: r.get(0)?,
        first_id: r.get(1)?,
        second_id: r.get(2)?,
        deleted_at: timestamp(r, 3)?,
        observed: serde_json::from_str(r.get_ref(4)?.as_str()?)?,
    })
}

fn marker(conn: &Connection, kind: &str, first: &str, second: &str) -> Result<Option<Deletion>> {
    query_opt(
        conn,
        "SELECT kind,first_id,second_id,deleted_at,observed FROM business_tombstones
         WHERE kind=?1 AND first_id=?2 AND second_id=?3",
        params![kind, first, second],
        read_deletion,
    )
}

fn merge_marker(tx: &Transaction<'_>, d: &Deletion) -> Result<Option<Deletion>> {
    if let Some(old) = marker(tx, &d.kind, &d.first_id, &d.second_id)? {
        if (old.deleted_at, &old.observed) >= (d.deleted_at, &d.observed) {
            return Ok(Some(old));
        }
    }
    tx.execute(
        "INSERT INTO business_tombstones(kind,first_id,second_id,deleted_at,observed,sync_seq)
        VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(kind,first_id,second_id) DO UPDATE SET
        deleted_at=excluded.deleted_at, observed=excluded.observed, sync_seq=excluded.sync_seq",
        params![
            d.kind,
            d.first_id,
            d.second_id,
            format_ts(d.deleted_at),
            serde_json::to_string(&d.observed)?,
            next_sync_seq_tx(tx)?
        ],
    )?;
    Ok(None)
}

pub(super) fn export(
    conn: &Connection,
    after: i64,
    ids: &mut BTreeSet<String>,
    mut emit: impl FnMut(SyncRecord) -> Result<()>,
) -> Result<()> {
    let mut stmt=conn.prepare("SELECT kind,first_id,second_id,deleted_at,observed FROM business_tombstones WHERE sync_seq>?1")?;
    let mut rows = stmt.query([after])?;
    while let Some(r) = rows.next()? {
        emit(SyncRecord::Deletion(read_deletion(r)?))?;
    }
    let mut stmt = conn.prepare(
        "SELECT parent_id,child_id,rel_name,updated_at,peer_label FROM entity_relations WHERE sync_seq>?1",
    )?;
    let mut rows = stmt.query([after])?;
    while let Some(r) = rows.next()? {
        let edge = read_edge(r)?;
        ids.insert(edge.parent_id.clone());
        ids.insert(edge.child_id.clone());
        emit(SyncRecord::Relation(edge))?;
    }
    Ok(())
}

// 无法判定归属的原始业务数据按内容去重；没有判决历史、队列或重放操作。
pub(super) fn supplement(tx: &Transaction<'_>, id: &str, data: &str) -> Result<()> {
    let digest = BlobHash::sha256_from_bytes(data.as_bytes());
    let added = tx.execute(
        "INSERT INTO entity_supplements(entity_id,digest,data_json) VALUES (?1,?2,?3)
        ON CONFLICT(entity_id,digest) DO NOTHING",
        params![id, digest.as_str(), data],
    )?;
    if added != 0 {
        warn_log(&format!(
            "preserved alternate data for entity {id} ({digest})"
        ));
        mark_entity_tx(tx, id)?;
    }
    Ok(())
}

pub(super) fn tree_deleted(conn: &Connection, name: &str, created: DateTime<Utc>) -> Result<bool> {
    Ok(marker(conn, "tree", name, "")?.is_some_and(|d| d.deleted_at >= created))
}

pub(super) fn merge_deletions(
    tx: &Transaction<'_>,
    deletions: &[Deletion],
    refresh: &mut BTreeSet<String>,
) -> Result<()> {
    for d in deletions {
        let previous = merge_marker(tx, d)?;
        let d = previous.as_ref().unwrap_or(d);
        let id = &d.first_id;
        match d.kind.as_str() {
            "tree" => {
                refresh.insert(id.clone());
                // 对端从未见过的挂载不做级联删除；保留非空树。
                let deleted = tx.execute(
                    "DELETE FROM trees WHERE name=?1 AND created_at<=?2
                    AND NOT EXISTS(SELECT 1 FROM tree_entries WHERE tree_id=trees.id)",
                    params![id, format_ts(d.deleted_at)],
                )?;
                if deleted == 0 && trees::find_tree_id(tx, id)?.is_some() {
                    warn_log(&format!(
                        "kept nonempty or recreated tree {id} despite deletion"
                    ));
                }
            }
            "relation" => {
                if let Some(local) = edge(tx, id, &d.second_id)? {
                    if removed_edge(tx, &local, d)? {
                        unlink(tx, id, &d.second_id)?;
                    }
                }
            }
            "ai" => {
                let (text, vector) = ai_bases(tx, id)?;
                if let Some(local) = ai::get_ai_semantics_conn(tx, id)? {
                    if cleared(tx, d, local.updated_at, &text, &json!({"semantic":local}))? {
                        tx.execute("DELETE FROM ai_semantics WHERE entity_id=?1", [id])?;
                    }
                }
                if let Some(local) = ai::get_ai_embedding_conn(tx, id)? {
                    if cleared(
                        tx,
                        d,
                        local.updated_at,
                        &vector,
                        &json!({"embedding":local}),
                    )? {
                        tx.execute(
                            "DELETE FROM ai_semantics_embeddings WHERE entity_id=?1",
                            [id],
                        )?;
                    }
                }
            }
            _ => bail!("invalid deletion kind"),
        }
    }
    Ok(())
}

// 删除只确认本端实际见过的值。另一台机器可能有同一时间戳的不同内容。
pub(super) fn fingerprint(data: &serde_json::Value) -> String {
    BlobHash::sha256_from_bytes(data.to_string().as_bytes()).to_string()
}

fn ai_bases(tx: &Transaction<'_>, id: &str) -> Result<(Option<String>, Option<String>)> {
    Ok(query_opt(
        tx,
        "SELECT peer_ai,peer_vector FROM entities WHERE id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?
    .unwrap_or_default())
}

pub(super) fn ai_observed(tx: &Transaction<'_>, id: &str) -> Result<Vec<String>> {
    let (text, vector) = ai_bases(tx, id)?;
    Ok([
        ai::get_ai_semantics_conn(tx, id)?.map(|s| fingerprint(&json!({"semantic":s}))),
        ai::get_ai_embedding_conn(tx, id)?.map(|v| fingerprint(&json!({"embedding":v}))),
        text,
        vector,
    ]
    .into_iter()
    .flatten()
    .collect())
}

// 每个可覆盖的值只记最近从对方接收的摘要。能确认是已共享的旧值时，
// 单边正常修改不产生补充记录。两边各自改过、无法确认时仍保留原值。
pub(super) fn preserve_unseen<'a>(
    tx: &Transaction<'_>,
    id: &str,
    data: &serde_json::Value,
    mut known: impl Iterator<Item = &'a String>,
) -> Result<bool> {
    let hash = fingerprint(data);
    if known.any(|h| h == &hash) {
        return Ok(false);
    }
    supplement(tx, id, &data.to_string())?;
    Ok(true)
}

fn cleared(
    tx: &Transaction<'_>,
    d: &Deletion,
    at: DateTime<Utc>,
    base: &Option<String>,
    data: &serde_json::Value,
) -> Result<bool> {
    if at > d.deleted_at {
        return Ok(false);
    }
    preserve_unseen(tx, &d.first_id, data, d.observed.iter().chain(base))?;
    Ok(true)
}

pub(super) fn merge_ai(tx: &Transaction<'_>, local: Option<&Branch>, b: &Branch) -> Result<()> {
    let id = &b.id;
    for raw in &b.supplements {
        supplement(tx, id, raw)?;
    }
    let semantic = b
        .semantic
        .as_ref()
        .filter(|s| Some(*s) != local.and_then(|l| l.semantic.as_ref()));
    let embedding = b
        .embedding
        .as_ref()
        .filter(|v| Some(*v) != local.and_then(|l| l.embedding.as_ref()));
    if semantic.is_none() && embedding.is_none() {
        return Ok(());
    }
    let clear = marker(tx, "ai", id, "")?;
    let mut text = None;
    let mut vector = None;
    if let Some(s) = semantic {
        let data = json!({"semantic":s});
        let mut apply = true;
        if let Some(d) = &clear {
            apply = !cleared(tx, d, s.updated_at, &b.peer_ai, &data)?;
        }
        if let Some(old) = local.and_then(|l| l.semantic.as_ref()).filter(|_| apply) {
            let current = (
                &old.description,
                &old.tags_json,
                old.status.as_str(),
                &old.model,
            );
            let incoming = (&s.description, &s.tags_json, s.status.as_str(), &s.model);
            apply = (s.updated_at, incoming) > (old.updated_at, current);
            if current != incoming {
                let other = if apply { old } else { s };
                let known = local
                    .and_then(|l| l.peer_ai.as_ref())
                    .into_iter()
                    .chain(&b.peer_ai);
                preserve_unseen(tx, id, &json!({"semantic":other}), known)?;
            }
        }
        if apply {
            ai::upsert_semantic_conn(tx, s)?;
            text = Some(fingerprint(&data));
        }
    }
    if let Some(v) = embedding {
        let data = json!({"embedding":v});
        let mut apply = true;
        if let Some(d) = &clear {
            apply = !cleared(tx, d, v.updated_at, &b.peer_vector, &data)?;
        }
        if let Some(old) = local.and_then(|l| l.embedding.as_ref()).filter(|_| apply) {
            apply = (v.updated_at, &v.model, &v.embedding)
                > (old.updated_at, &old.model, &old.embedding);
            if v.model != old.model || v.embedding != old.embedding {
                let other = if apply { old } else { v };
                let known = local
                    .and_then(|l| l.peer_vector.as_ref())
                    .into_iter()
                    .chain(&b.peer_vector);
                preserve_unseen(tx, id, &json!({"embedding":other}), known)?;
            }
        }
        if apply {
            ai::upsert_embedding_conn(tx, v)?;
            vector = Some(fingerprint(&data));
        }
    }
    if text.is_some() || vector.is_some() {
        tx.execute("UPDATE entities SET peer_ai=coalesce(?1,peer_ai),peer_vector=coalesce(?2,peer_vector),sync_seq=?3 WHERE id=?4",
            params![text,vector,next_sync_seq_tx(tx)?,id])?;
    }
    Ok(())
}

pub(super) fn local_edges(conn: &Connection, id: &str) -> Result<Vec<Relation>> {
    query_all(
        conn,
        "SELECT parent_id,child_id,rel_name,updated_at,peer_label FROM entity_relations
         WHERE parent_id=?1 OR child_id=?1",
        [id],
        read_edge,
    )
}

fn read_edge(r: &rusqlite::Row<'_>) -> Result<Relation> {
    Ok(Relation {
        parent_id: r.get(0)?,
        child_id: r.get(1)?,
        rel_name: r.get(2)?,
        peer_label: r.get(4)?,
        updated_at: timestamp(r, 3)?,
    })
}

pub(super) fn edge(conn: &Connection, parent: &str, child: &str) -> Result<Option<Relation>> {
    query_opt(
        conn,
        "SELECT parent_id,child_id,rel_name,updated_at,peer_label FROM entity_relations
         WHERE parent_id=?1 AND child_id=?2",
        params![parent, child],
        read_edge,
    )
}

impl Relation {
    pub(super) fn data(&self) -> serde_json::Value {
        json!({"relation":{"parent_id":self.parent_id,"child_id":self.child_id,
            "rel_name":self.rel_name,"updated_at":self.updated_at}})
    }
}

fn removed_edge(tx: &Transaction<'_>, r: &Relation, d: &Deletion) -> Result<bool> {
    if r.updated_at > d.deleted_at {
        return Ok(false);
    }
    if preserve_unseen(
        tx,
        &r.parent_id,
        &r.data(),
        d.observed.iter().chain(&r.peer_label),
    )? {
        supplement(tx, &r.child_id, &r.data().to_string())?;
    }
    Ok(true)
}

pub(super) fn merge_relations(tx: &Transaction<'_>, edges: &[Relation]) -> Result<()> {
    for r in edges {
        let (parent, child) = (&r.parent_id, &r.child_id);
        if let Some(d) = marker(tx, "relation", parent, child)? {
            if removed_edge(tx, r, &d)? {
                continue;
            }
        }
        let old = edge(tx, parent, child)?;
        if let Some(old) = &old {
            if old.rel_name == r.rel_name && old.updated_at == r.updated_at {
                continue;
            }
            let newer = (r.updated_at, &r.rel_name) > (old.updated_at, &old.rel_name);
            if r.rel_name != old.rel_name {
                let other = if newer { old } else { r };
                if preserve_unseen(
                    tx,
                    parent,
                    &other.data(),
                    old.peer_label.iter().chain(&r.peer_label),
                )? {
                    supplement(tx, child, &other.data().to_string())?;
                }
            }
            if !newer {
                continue;
            }
        }
        tx.execute(
            "INSERT INTO entity_relations(parent_id,child_id,rel_name,updated_at,sync_seq,peer_label)
            VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(parent_id,child_id) DO UPDATE SET
            rel_name=excluded.rel_name,updated_at=excluded.updated_at,sync_seq=excluded.sync_seq,peer_label=excluded.peer_label",
            params![
                parent,
                child,
                r.rel_name,
                format_ts(r.updated_at),
                next_sync_seq_tx(tx)?,
                fingerprint(&r.data())
            ],
        )?;
        if old.is_none() && would_cycle(tx, parent, child, false)? {
            refresh_component(tx, parent)?;
        }
    }
    Ok(())
}

pub(super) fn unlink(tx: &Transaction<'_>, parent: &str, child: &str) -> Result<bool> {
    if tx.execute(
        "DELETE FROM entity_relations WHERE parent_id=?1 AND child_id=?2",
        params![parent, child],
    )? == 0
    {
        return Ok(false);
    }
    let now = now_rfc3339();
    touch_entity_detached_tx(tx, parent, &now)?;
    touch_entity_detached_tx(tx, child, &now)?;
    if tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM entity_relations WHERE active=0)",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        refresh_component(tx, parent)?;
    }
    Ok(true)
}

pub(super) fn would_cycle(
    tx: &Transaction<'_>,
    parent: &str,
    child: &str,
    ordered: bool,
) -> Result<bool> {
    Ok(tx.prepare_cached(
        "WITH RECURSIVE reachable(id) AS (
             SELECT ?1 UNION SELECT r.child_id FROM entity_relations r
             JOIN reachable ON r.parent_id=reachable.id WHERE r.active=1 AND (NOT ?3 OR r.parent_id<?2)
         ) SELECT EXISTS(SELECT 1 FROM reachable WHERE id=?2)"
    )?.query_row(params![child,parent,ordered],|r|r.get(0))?)
}

// 仅在新边闭环或解除关系可能恢复被禁用的边时，按固定顺序重新选取该连通分量的边。
fn refresh_component(tx: &Transaction<'_>, root: &str) -> Result<()> {
    let edges: Vec<(String, String, bool)> = query_all(
        tx,
        "WITH RECURSIVE nodes(id) AS (
            SELECT ?1
            UNION SELECT child_id FROM entity_relations JOIN nodes ON parent_id=nodes.id
            UNION SELECT parent_id FROM entity_relations JOIN nodes ON child_id=nodes.id
        ) SELECT parent_id,child_id,active FROM entity_relations
          WHERE parent_id IN nodes ORDER BY parent_id,child_id",
        [root],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    // 依次考虑按父 ID 排在前面的边。到达当前父节点后无需再遍历其出边。
    for (p, c, was_active) in edges {
        let active = !would_cycle(tx, &p, &c, true)?;
        if active != was_active {
            if !active {
                warn_log(&format!("cycle: preserved inactive relation {p} -> {c}"));
            }
            tx.execute(
                "UPDATE entity_relations SET active=?3 WHERE parent_id=?1 AND child_id=?2",
                params![p, c, active],
            )?;
        }
    }
    Ok(())
}
