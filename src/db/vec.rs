//! External vector math, storage, dynamic sqlite-vec (`vec0`), and cosine search.
use std::path::Path;

use anyhow::{anyhow, bail, ensure, Result};
use chrono::Utc;
use rusqlite::{params, Connection, Params};
use tracing::warn;

use super::{
    entity_exists_conn, format_utc, parse_utc, query_all, query_opt, table_exists,
    validate_sqlite_vec_extension_path, MetaDb,
};
use crate::model::{
    clamp_search_limit, AiSemanticEmbeddingRecord, AiSemanticStatus, VecBackend, VectorSearchHit,
    VectorSearchResult,
};

pub fn cosine_similarity(left: &[f32], right: &[f32]) -> f32 {
    if left.is_empty() || left.len() != right.len() {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut norm_left = 0.0f64;
    let mut norm_right = 0.0f64;
    for (&lhs, &rhs) in left.iter().zip(right) {
        let lhs = f64::from(lhs);
        let rhs = f64::from(rhs);
        if !lhs.is_finite() || !rhs.is_finite() {
            return 0.0;
        }
        dot += lhs * rhs;
        norm_left += lhs * lhs;
        norm_right += rhs * rhs;
    }
    let denom = norm_left.sqrt() * norm_right.sqrt();
    if denom == 0.0 {
        0.0
    } else {
        ((dot / denom) as f32).clamp(-1.0, 1.0)
    }
}

pub fn validate_embedding_vector(values: &[f32]) -> Result<()> {
    ensure!(!values.is_empty(), "embedding vector must not be empty");
    ensure!(
        values.iter().all(|value| value.is_finite()),
        "embedding vector values must be finite"
    );
    Ok(())
}

pub fn normalize_embedding_f32(values: &[f32]) -> Result<Vec<f32>> {
    validate_embedding_vector(values)?;
    let norm = values
        .iter()
        .map(|&value| f64::from(value).powi(2))
        .sum::<f64>()
        .sqrt();
    ensure!(
        norm.is_finite() && norm != 0.0,
        "embedding vector requires a non-zero L2 norm"
    );
    Ok(values
        .iter()
        .map(|&value| (f64::from(value) / norm) as f32)
        .collect())
}

pub fn encode_embedding_f32_le(values: &[f32]) -> Result<Vec<u8>> {
    validate_embedding_vector(values)?;
    Ok(values
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect())
}

pub fn decode_embedding_f32_le(bytes: &[u8]) -> Result<Vec<f32>> {
    ensure!(
        !bytes.is_empty() && bytes.len() % 4 == 0,
        "embedding blob length is not a multiple of 4"
    );
    let values: Vec<f32> = bytes
        .chunks_exact(4)
        .map(|chunk| f32::from_le_bytes(chunk.try_into().expect("chunk length is 4")))
        .collect();
    validate_embedding_vector(&values)?;
    Ok(values)
}

/// Extract the vector dimension `N` from a `vec0` DDL statement containing `float[N]`.
pub(crate) fn parse_vec0_dimension(create_sql: &str) -> Option<usize> {
    let lower = create_sql.to_ascii_lowercase();
    let start = lower.find("float[")? + "float[".len();
    let rest = &lower[start..];
    let end = rest.find(']')?;
    let dim: usize = rest[..end].trim().parse().ok()?;
    (dim > 0).then_some(dim)
}

/// Inspect an existing `ai_semantics_vec` table, returning `Ok(None)` if absent,
/// `Ok(Some(dim))` if it is a compatible `vec0` virtual table, or `Err` if incompatible.
fn inspect_vec0_table(conn: &Connection) -> Result<Option<usize>> {
    let table_kind: Option<String> = query_opt(
        conn,
        "SELECT type FROM pragma_table_list WHERE schema = 'main' AND name = 'ai_semantics_vec'",
        [],
        |row| row.get(0),
    )?;
    let Some(kind) = table_kind else {
        return Ok(None);
    };
    ensure!(
        kind.eq_ignore_ascii_case("virtual"),
        "existing ai_semantics_vec is not a virtual table (type={kind})"
    );
    conn.prepare(
        "SELECT entity_id FROM ai_semantics_vec WHERE embedding MATCH ?1 AND k = ?2 LIMIT 0",
    )?;
    let create_sql: Option<String> = query_opt(
        conn,
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'ai_semantics_vec'",
        [],
        |row| row.get(0),
    )?;
    let dim = create_sql
        .as_deref()
        .and_then(parse_vec0_dimension)
        .ok_or_else(|| anyhow!("unable to determine dimension of existing ai_semantics_vec"))?;
    Ok(Some(dim))
}

/// Create or rebuild the `ai_semantics_vec` virtual table for `dim` dimensions and
/// backfill all matching rows from `ai_semantics_embeddings`.
fn create_or_rebuild_vec0_table(conn: &Connection, dim: usize, drop_existing: bool) -> Result<()> {
    ensure!(dim > 0, "vec0 dimension must be > 0");
    if drop_existing {
        conn.execute("DROP TABLE IF EXISTS ai_semantics_vec", [])?;
    }
    let byte_len = dim
        .checked_mul(4)
        .ok_or_else(|| anyhow!("vec0 dimension overflow: {dim}"))?;
    conn.execute_batch(&format!(
        "CREATE VIRTUAL TABLE IF NOT EXISTS ai_semantics_vec \
         USING vec0(entity_id TEXT PRIMARY KEY, embedding float[{dim}]);\n\
         INSERT INTO ai_semantics_vec (entity_id, embedding) \
         SELECT entity_id, embedding_f32 FROM ai_semantics_embeddings \
         WHERE dim = {dim} AND length(embedding_f32) = {byte_len} \
           AND entity_id NOT IN (SELECT entity_id FROM ai_semantics_vec);"
    ))?;
    Ok(())
}

/// Ensure `ai_semantics_vec` exists with `target_dim`.
///
/// Never silently drops an existing `vec0` index on a single write mismatch;
/// changing index dimensions requires an explicit `rebuild_vec_index` call.
fn ensure_vec0_table_for_dim(conn: &Connection, target_dim: usize) -> Result<()> {
    match inspect_vec0_table(conn)? {
        None => {
            create_or_rebuild_vec0_table(conn, target_dim, false)?;
        }
        Some(existing_dim) if existing_dim == target_dim => {}
        Some(existing_dim) => {
            bail!(
                "embedding dimension mismatch: got {target_dim}, but existing ai_semantics_vec index \
                 has dimension {existing_dim}; rebuild the vector index explicitly via `snow ai rebuild-vec`"
            );
        }
    }
    Ok(())
}

fn init_vec_extension(
    conn: &Connection,
    ext_path: &Path,
    configured_dim: Option<usize>,
) -> Result<()> {
    validate_sqlite_vec_extension_path(ext_path)
        .map_err(|err| anyhow!("sqlite-vec extension rejected: {err}"))?;
    unsafe {
        conn.load_extension_enable()?;
        let load_res = conn.load_extension(ext_path, None);
        let _ = conn.load_extension_disable();
        load_res
    }
    .map_err(|err| anyhow!("failed to load sqlite-vec extension: {err}"))?;

    let existing_vec0_dim = inspect_vec0_table(conn)?;
    if let Some(dim) = configured_dim {
        match existing_vec0_dim {
            Some(existing_dim) if existing_dim != dim => {
                bail!(
                    "existing ai_semantics_vec index dimension {existing_dim} does not match \
                     configured ai.embedding_dim {dim}; run `snow ai rebuild-vec --dim {dim}` explicitly"
                );
            }
            _ => {
                create_or_rebuild_vec0_table(conn, dim, false)?;
            }
        }
        return Ok(());
    }

    if let Some(existing_dim) = existing_vec0_dim {
        create_or_rebuild_vec0_table(conn, existing_dim, false)?;
        return Ok(());
    }

    // No existing vec0 table and no explicit config: infer from existing stored embeddings
    // if present, otherwise defer table creation until the first embedding is written.
    let stored_dims: Vec<i64> = query_all(
        conn,
        "SELECT DISTINCT dim FROM ai_semantics_embeddings ORDER BY dim",
        [],
        |row| row.get(0),
    )?;
    match stored_dims.as_slice() {
        [] => {}
        [only_dim] if *only_dim > 0 => {
            create_or_rebuild_vec0_table(conn, *only_dim as usize, false)?;
        }
        dims => {
            let latest_dim: Option<i64> = query_opt(
                conn,
                "SELECT dim FROM ai_semantics_embeddings ORDER BY updated_at DESC LIMIT 1",
                [],
                |row| row.get(0),
            )?;
            if let Some(dim) = latest_dim.filter(|&val| val > 0) {
                warn!(
                    stored_dims = ?dims,
                    selected_dim = dim,
                    "multiple embedding dimensions exist; building ai_semantics_vec for most recent dimension"
                );
                create_or_rebuild_vec0_table(conn, dim as usize, false)?;
            }
        }
    }
    Ok(())
}

pub(super) fn configure_vec_extension(
    conn: &Connection,
    ext_path: Option<&Path>,
    configured_dim: Option<usize>,
) -> (VecBackend, Option<String>) {
    let Some(path) = ext_path.filter(|candidate| !candidate.as_os_str().is_empty()) else {
        return (VecBackend::ExactCosine, None);
    };
    match init_vec_extension(conn, path, configured_dim) {
        Ok(()) => (VecBackend::SqliteVec, None),
        Err(err) => {
            warn!(error = %err, "disabling sqlite-vec backend; falling back to exact cosine");
            (VecBackend::ExactCosine, Some(err.to_string()))
        }
    }
}

pub(super) fn vec0_delete_conn(conn: &Connection, entity_id: &str) -> Result<()> {
    if table_exists(conn, "ai_semantics_vec")? {
        conn.execute(
            "DELETE FROM ai_semantics_vec WHERE entity_id = ?1",
            params![entity_id],
        )?;
    }
    Ok(())
}

fn collect_vector_hits(
    conn: &Connection,
    join_and_where: &str,
    params: impl Params,
    query: &[f32],
    limit: usize,
) -> Result<Vec<VectorSearchHit>> {
    let sql = format!(
        "SELECT
             e.entity_id,
             e.model,
             e.dim,
             e.embedding_f32,
             s.description,
             s.tags_json,
             s.status,
             s.model
         FROM ai_semantics_embeddings e
         LEFT JOIN ai_semantics s ON s.entity_id = e.entity_id
         {join_and_where}"
    );
    let mut stmt = conn.prepare(&sql)?;
    let mut hits: Vec<VectorSearchHit> = stmt
        .query_map(params, |row| {
            let entity_id: String = row.get(0)?;
            let embedding_model: String = row.get(1)?;
            let declared_dim: i64 = row.get(2)?;
            let raw_bytes: Vec<u8> = row.get(3)?;
            let description: Option<String> = row.get(4)?;
            let tags_json: Option<String> = row.get(5)?;
            let raw_status: Option<String> = row.get(6)?;
            let semantic_model: Option<String> = row.get(7)?;

            let embedding = match decode_embedding_f32_le(&raw_bytes) {
                Ok(values) => values,
                Err(err) => {
                    warn!(
                        entity_id = %entity_id,
                        error = %err,
                        "skipping corrupt embedding row during vector search"
                    );
                    return Ok(None);
                }
            };
            if declared_dim <= 0 || embedding.len() != declared_dim as usize {
                warn!(
                    entity_id = %entity_id,
                    declared_dim,
                    actual_dim = embedding.len(),
                    "skipping embedding row with mismatched dimension metadata"
                );
                return Ok(None);
            }
            if embedding.len() != query.len() {
                return Ok(None);
            }
            let status = match raw_status
                .as_deref()
                .map(str::parse::<AiSemanticStatus>)
                .transpose()
            {
                Ok(parsed) => parsed,
                Err(err) => {
                    warn!(
                        entity_id = %entity_id,
                        raw_status = ?raw_status,
                        error = %err,
                        "skipping vector search hit with corrupt ai_semantics status"
                    );
                    return Ok(None);
                }
            };

            Ok(Some(VectorSearchHit {
                entity_id,
                description,
                tags_json,
                status,
                model: semantic_model.or_else(|| Some(embedding_model.clone())),
                embedding_model,
                score: cosine_similarity(query, &embedding),
            }))
        })?
        .filter_map(Result::transpose)
        .collect::<rusqlite::Result<_>>()?;

    hits.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.entity_id.cmp(&right.entity_id))
    });
    hits.truncate(limit);
    Ok(hits)
}

impl MetaDb {
    pub fn store_embedding(
        &self,
        entity_id: &str,
        model: &str,
        values: &[f32],
    ) -> Result<AiSemanticEmbeddingRecord> {
        let updated_at = Utc::now();
        let embedding = normalize_embedding_f32(values)?;
        if let Some(expected_dim) = self.configured_embedding_dim {
            ensure!(
                embedding.len() == expected_dim,
                "embedding dimension mismatch: got {}, configured ai.embedding_dim is {expected_dim}",
                embedding.len()
            );
        }
        let encoded = encode_embedding_f32_le(&embedding)?;
        let dim = embedding.len();
        self.with_tx(|tx| {
            ensure!(
                entity_exists_conn(tx, entity_id)?,
                "not found: entity {entity_id}"
            );
            tx.execute(
                "INSERT OR REPLACE INTO ai_semantics_embeddings
                 (entity_id, model, dim, embedding_f32, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    entity_id,
                    model,
                    dim as i64,
                    &encoded,
                    format_utc(updated_at)
                ],
            )?;
            if self.vec_backend == VecBackend::SqliteVec {
                ensure_vec0_table_for_dim(tx, dim)?;
                tx.execute(
                    "DELETE FROM ai_semantics_vec WHERE entity_id = ?1",
                    params![entity_id],
                )?;
                tx.execute(
                    "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
                    params![entity_id, &encoded],
                )?;
            }
            Ok(())
        })?;
        Ok(AiSemanticEmbeddingRecord {
            entity_id: entity_id.to_string(),
            model: model.to_string(),
            dim,
            embedding,
            updated_at,
        })
    }

    pub fn get_embedding(&self, entity_id: &str) -> Result<Option<AiSemanticEmbeddingRecord>> {
        let conn = self.lock()?;
        let row: Option<(String, String, i64, Vec<u8>, String)> = query_opt(
            &conn,
            "SELECT entity_id, model, dim, embedding_f32, updated_at
             FROM ai_semantics_embeddings
             WHERE entity_id = ?1",
            params![entity_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )?;
        let Some((entity_id, model, declared_dim, raw_bytes, updated_at)) = row else {
            return Ok(None);
        };
        let embedding = decode_embedding_f32_le(&raw_bytes)?;
        ensure!(
            declared_dim > 0 && embedding.len() == declared_dim as usize,
            "corrupt embedding dimension for {entity_id}: declared {declared_dim}, actual {}",
            embedding.len()
        );
        Ok(Some(AiSemanticEmbeddingRecord {
            entity_id,
            model,
            dim: embedding.len(),
            embedding,
            updated_at: parse_utc(&updated_at, "ai_semantics_embeddings.updated_at")?,
        }))
    }

    pub fn search_vector(&self, query: &[f32], limit: Option<usize>) -> Result<VectorSearchResult> {
        let effective_limit = clamp_search_limit(limit);
        let normalized_query = normalize_embedding_f32(query)?;
        if let Some(expected_dim) = self.configured_embedding_dim {
            ensure!(
                normalized_query.len() == expected_dim,
                "query vector dimension mismatch: got {}, configured ai.embedding_dim is {expected_dim}",
                normalized_query.len()
            );
        }
        let conn = self.lock()?;
        if self.vec_backend == VecBackend::SqliteVec {
            match inspect_vec0_table(&conn) {
                Ok(Some(vec0_dim)) if vec0_dim == normalized_query.len() => {
                    let query_bytes = encode_embedding_f32_le(&normalized_query)?;
                    let candidate_k = (effective_limit * 4).max(16) as i64;
                    let join_clause = "JOIN ai_semantics_vec v ON v.entity_id = e.entity_id
                                       WHERE v.embedding MATCH ?1 AND v.k = ?2";
                    match collect_vector_hits(
                        &conn,
                        join_clause,
                        params![query_bytes, candidate_k],
                        &normalized_query,
                        effective_limit,
                    ) {
                        Ok(results) => {
                            return Ok(VectorSearchResult {
                                limit: effective_limit,
                                backend: VecBackend::SqliteVec,
                                results,
                            });
                        }
                        Err(err) => {
                            warn!(
                                error = %err,
                                "sqlite-vec search failed; falling back to exact cosine search"
                            );
                        }
                    }
                }
                Ok(Some(vec0_dim)) => {
                    warn!(
                        vec0_dim,
                        query_dim = normalized_query.len(),
                        "query vector dimension differs from ai_semantics_vec; falling back to exact cosine search"
                    );
                }
                Ok(None) => {}
                Err(err) => {
                    warn!(
                        error = %err,
                        "failed to inspect ai_semantics_vec; falling back to exact cosine search"
                    );
                }
            }
        }
        let results = collect_vector_hits(&conn, "", [], &normalized_query, effective_limit)?;
        Ok(VectorSearchResult {
            limit: effective_limit,
            backend: VecBackend::ExactCosine,
            results,
        })
    }

    /// Explicitly rebuild `ai_semantics_vec` for `target_dim` (or `configured_embedding_dim`,
    /// or the sole existing embedding dimension in `ai_semantics_embeddings`).
    pub fn rebuild_vec_index(&self, target_dim: Option<usize>) -> Result<(usize, usize)> {
        ensure!(
            self.vec_backend == VecBackend::SqliteVec,
            "sqlite-vec backend is not active; configure [ai].sqlite_vec_path to rebuild vec0 index"
        );
        self.with_tx(|tx| {
            let dim = match target_dim.or(self.configured_embedding_dim) {
                Some(dim) => {
                    ensure!(dim > 0, "vec0 dimension must be >= 1");
                    dim
                }
                None => {
                    let stored_dims: Vec<i64> = query_all(
                        tx,
                        "SELECT DISTINCT dim FROM ai_semantics_embeddings ORDER BY dim",
                        [],
                        |row| row.get(0),
                    )?;
                    match stored_dims.as_slice() {
                        [only_dim] if *only_dim > 0 => *only_dim as usize,
                        [] => bail!("cannot infer vec0 dimension: no embeddings stored; pass --dim"),
                        dims => bail!(
                            "cannot infer vec0 dimension: multiple dimensions exist ({dims:?}); pass --dim"
                        ),
                    }
                }
            };
            create_or_rebuild_vec0_table(tx, dim, true)?;
            let indexed: i64 =
                tx.query_row("SELECT COUNT(*) FROM ai_semantics_vec", [], |row| row.get(0))?;
            Ok((dim, indexed as usize))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::parse_vec0_dimension;

    #[test]
    fn parses_dynamic_vec0_dimensions_from_ddl() {
        assert_eq!(
            parse_vec0_dimension(
                "CREATE VIRTUAL TABLE ai_semantics_vec USING vec0(entity_id TEXT PRIMARY KEY, embedding float[768])"
            ),
            Some(768)
        );
        assert_eq!(
            parse_vec0_dimension("CREATE VIRTUAL TABLE x USING vec0(e FLOAT[1536])"),
            Some(1536)
        );
        assert_eq!(
            parse_vec0_dimension("CREATE VIRTUAL TABLE x USING vec0(e float[0])"),
            None
        );
        assert_eq!(parse_vec0_dimension("CREATE TABLE x (a BLOB)"), None);
    }
}
