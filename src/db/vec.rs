//! External vector math, storage, optional sqlite-vec (`vec0`), and cosine search.
use std::path::Path;

use anyhow::{anyhow, ensure, Result};
use chrono::Utc;
use rusqlite::{params, Connection, Params};
use tracing::warn;

use super::*;
use crate::model::{VecBackend::*, *};

pub const VEC0_DIMENSION: usize = 128;

pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.is_empty() || a.len() != b.len() {
        return 0.0;
    }
    let (mut d, mut x, mut y) = (0.0, 0.0, 0.0);
    for (&l, &r) in a.iter().zip(b) {
        let (l, r) = (f64::from(l), f64::from(r));
        if !(l.is_finite() && r.is_finite()) {
            return 0.0;
        }
        d += l * r;
        x += l * l;
        y += r * r;
    }
    let den = x.sqrt() * y.sqrt();
    if den == 0.0 {
        0.0
    } else {
        ((d / den) as f32).clamp(-1.0, 1.0)
    }
}

pub fn validate_embedding_vector(v: &[f32]) -> Result<()> {
    ensure!(!v.is_empty(), "embedding vector must not be empty");
    ensure!(v.iter().all(|x| x.is_finite()), "vector must be finite");
    Ok(())
}

pub fn normalize_embedding_f32(v: &[f32]) -> Result<Vec<f32>> {
    validate_embedding_vector(v)?;
    let n = v.iter().map(|&x| f64::from(x).powi(2)).sum::<f64>().sqrt();
    ensure!(n.is_finite() && n != 0.0, "non-zero L2 norm required");
    Ok(v.iter().map(|&x| (f64::from(x) / n) as f32).collect())
}

pub fn encode_embedding_f32_le(v: &[f32]) -> Result<Vec<u8>> {
    validate_embedding_vector(v)?;
    Ok(v.iter().flat_map(|x| x.to_le_bytes()).collect())
}

pub fn decode_embedding_f32_le(b: &[u8]) -> Result<Vec<f32>> {
    ensure!(!b.is_empty() && (b.len() & 3) == 0, "not a multiple of 4");
    let v: Vec<f32> = b
        .chunks_exact(4)
        .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
        .collect();
    validate_embedding_vector(&v)?;
    Ok(v)
}

fn init_vec0(conn: &Connection, p: &Path) -> Result<()> {
    validate_sqlite_vec_extension_path(p)
        .map_err(|e| anyhow!("sqlite-vec extension rejected: {e}"))?;
    unsafe {
        conn.load_extension_enable()?;
        let r = conn.load_extension(p, None);
        let _ = conn.load_extension_disable();
        r
    }
    .map_err(|e| anyhow!("failed to load sqlite-vec extension: {e}"))?;
    let q = "SELECT type FROM pragma_table_list WHERE schema='main' AND name='ai_semantics_vec'";
    if let Some(k) = query_opt(conn, q, [], |r| r.get::<_, String>(0))? {
        ensure!(k.eq_ignore_ascii_case("virtual"), "bad ai_semantics_vec");
        let chk =
            "SELECT entity_id FROM ai_semantics_vec WHERE embedding MATCH ?1 AND k=?2 LIMIT 0";
        conn.prepare(chk)?;
    }
    let d = VEC0_DIMENSION;
    conn.execute_batch(&format!(
        "CREATE VIRTUAL TABLE IF NOT EXISTS ai_semantics_vec USING vec0(entity_id TEXT PRIMARY KEY,embedding float[{d}]);\
INSERT INTO ai_semantics_vec SELECT entity_id,embedding_f32 FROM ai_semantics_embeddings \
WHERE dim={d} AND length(embedding_f32)={} AND entity_id NOT IN (SELECT entity_id FROM ai_semantics_vec);",
        d * 4
    ))?;
    Ok(())
}

pub(super) fn configure_vec_extension(
    conn: &Connection,
    cfg: Option<&Path>,
) -> (VecBackend, Option<String>) {
    let Some(p) = cfg.filter(|p| !p.as_os_str().is_empty()) else {
        return (ExactCosine, None);
    };
    init_vec0(conn, p)
        .map(|()| (SqliteVec, None))
        .unwrap_or_else(|e| {
            warn!("{e}");
            (ExactCosine, Some(e.to_string()))
        })
}

pub(super) fn vec0_delete_conn(conn: &Connection, id: &str) -> rusqlite::Result<()> {
    conn.execute("DELETE FROM ai_semantics_vec WHERE entity_id=?1", [id])?;
    Ok(())
}

fn collect_hits(
    conn: &Connection,
    extra: &str,
    p: impl Params,
    q: &[f32],
    lim: usize,
) -> Result<Vec<VectorSearchHit>> {
    let sql = format!(
        "SELECT e.entity_id,e.model,e.dim,e.embedding_f32,s.description,s.tags_json,s.status,s.model \
FROM ai_semantics_embeddings e LEFT JOIN ai_semantics s ON s.entity_id=e.entity_id {extra}"
    );
    let mut s = conn.prepare(&sql)?;
    let mut hits: Vec<_> = s
        .query_map(p, |r| {
            let (em, dim, b, st, sm): (String, i64, Vec<u8>, Option<String>, Option<String>) =
                (r.get(1)?, r.get(2)?, r.get(3)?, r.get(6)?, r.get(7)?);
            let Ok(emb) = decode_embedding_f32_le(&b) else {
                return Ok(None);
            };
            if dim <= 0 || emb.len() != dim as usize || emb.len() != q.len() {
                return Ok(None);
            }
            let Ok(status) = st.map(|x| x.parse()).transpose() else {
                return Ok(None);
            };
            Ok(Some(VectorSearchHit {
                entity_id: r.get(0)?,
                description: r.get(4)?,
                tags_json: r.get(5)?,
                status,
                model: sm.or_else(|| Some(em.clone())),
                embedding_model: em,
                score: cosine_similarity(q, &emb),
            }))
        })?
        .filter_map(Result::transpose)
        .collect::<rusqlite::Result<_>>()?;
    hits.sort_by(|l, r| {
        r.score
            .total_cmp(&l.score)
            .then_with(|| l.entity_id.cmp(&r.entity_id))
    });
    hits.truncate(lim);
    Ok(hits)
}

impl MetaDb {
    pub fn store_embedding(
        &self,
        id: &str,
        m: &str,
        v: &[f32],
    ) -> Result<AiSemanticEmbeddingRecord> {
        let (at, emb) = (Utc::now(), normalize_embedding_f32(v)?);
        let b = encode_embedding_f32_le(&emb)?;
        let ins = "INSERT OR REPLACE INTO ai_semantics_embeddings VALUES(?1,?2,?3,?4,?5)";
        self.with_tx(|tx| {
            ensure!(entity_exists_conn(tx, id)?, "not found: entity {id}");
            tx.execute(ins, params![id, m, emb.len() as i64, &b, format_utc(at)])?;
            if self.vec_backend == SqliteVec {
                vec0_delete_conn(tx, id)?;
                if emb.len() == VEC0_DIMENSION {
                    tx.execute(
                        "INSERT INTO ai_semantics_vec VALUES(?1,?2)",
                        params![id, &b],
                    )?;
                }
            }
            Ok(())
        })?;
        Ok(AiSemanticEmbeddingRecord {
            entity_id: id.into(),
            model: m.into(),
            dim: emb.len(),
            embedding: emb,
            updated_at: at,
        })
    }

    pub fn get_embedding(&self, id: &str) -> Result<Option<AiSemanticEmbeddingRecord>> {
        let q = "SELECT * FROM ai_semantics_embeddings WHERE entity_id=?1";
        let row: Option<(_, _, i64, Vec<u8>, String)> = query_opt(&*self.lock()?, q, [id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?;
        let Some((entity_id, model, dim, b, at)) = row else {
            return Ok(None);
        };
        let embedding = decode_embedding_f32_le(&b)?;
        ensure!(dim > 0 && embedding.len() == dim as usize, "bad dim");
        Ok(Some(AiSemanticEmbeddingRecord {
            entity_id,
            model,
            dim: embedding.len(),
            embedding,
            updated_at: parse_utc(&at, "updated_at")?,
        }))
    }

    pub fn search_vector(&self, q: &[f32], lim: Option<usize>) -> Result<VectorSearchResult> {
        let (limit, q, conn) = (
            clamp_search_limit(lim),
            normalize_embedding_f32(q)?,
            self.lock()?,
        );
        let k = (limit * 4).max(16) as i64;
        let j = "JOIN ai_semantics_vec v ON v.entity_id=e.entity_id WHERE v.embedding MATCH ?1 AND v.k=?2";
        if self.vec_backend == SqliteVec && q.len() == VEC0_DIMENSION {
            let p = params![encode_embedding_f32_le(&q)?, k];
            if let Ok(results) = collect_hits(&conn, j, p, &q, limit) {
                return Ok(VectorSearchResult {
                    limit,
                    backend: SqliteVec,
                    results,
                });
            }
        }
        let results = collect_hits(&conn, "", [], &q, limit)?;
        Ok(VectorSearchResult {
            limit,
            backend: ExactCosine,
            results,
        })
    }
}
