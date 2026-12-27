//! Embedding vector math and optional sqlite-vec (`vec0`) extension support.
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Result};
use rusqlite::{params, Connection, Transaction, TransactionBehavior};
use tracing::warn;

use super::{query_all, validate_sqlite_vec_extension_path};
use crate::model::VecBackend;

pub const VEC0_DIMENSION: usize = 128;

pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.is_empty() || a.len() != b.len() {
        return 0.0;
    }
    let (mut dot, mut na, mut nb) = (0.0f64, 0.0f64, 0.0f64);
    for (left, right) in a.iter().zip(b.iter()) {
        let (l, r) = (f64::from(*left), f64::from(*right));
        if !l.is_finite() || !r.is_finite() {
            return 0.0;
        }
        dot += l * r;
        na += l * l;
        nb += r * r;
    }
    if na == 0.0 || nb == 0.0 {
        return 0.0;
    }
    ((dot / (na.sqrt() * nb.sqrt())) as f32).clamp(-1.0, 1.0)
}
pub fn validate_embedding_vector(values: &[f32]) -> Result<()> {
    if values.is_empty() {
        bail!("invalid database data: embedding vector must not be empty");
    }
    if values.iter().any(|v| !v.is_finite()) {
        bail!("invalid database data: embedding vector must be finite");
    }
    Ok(())
}
pub fn normalize_embedding_f32(values: &[f32]) -> Result<Vec<f32>> {
    validate_embedding_vector(values)?;
    let norm = values
        .iter()
        .map(|v| f64::from(*v) * f64::from(*v))
        .sum::<f64>()
        .sqrt();
    if !norm.is_finite() || norm == 0.0 {
        bail!("invalid database data: embedding vector must have a finite non-zero L2 norm");
    }
    let out: Vec<f32> = values
        .iter()
        .map(|v| (f64::from(*v) / norm) as f32)
        .collect();
    if out.iter().any(|v| !v.is_finite()) {
        bail!("invalid database data: normalized embedding vector is non-finite");
    }
    Ok(out)
}
pub fn encode_embedding_f32_le(values: &[f32]) -> Result<Vec<u8>> {
    validate_embedding_vector(values)?;
    let mut bytes = Vec::with_capacity(values.len() * 4);
    for v in values {
        bytes.extend_from_slice(&v.to_le_bytes());
    }
    Ok(bytes)
}
pub fn decode_embedding_f32_le(bytes: &[u8]) -> Result<Vec<f32>> {
    if bytes.is_empty() || (bytes.len() & 3) != 0 {
        bail!(
            "invalid database data: embedding blob length {} is not a multiple of 4",
            bytes.len()
        );
    }
    let values: Vec<f32> = bytes
        .chunks_exact(4)
        .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
        .collect();
    validate_embedding_vector(&values)?;
    Ok(values)
}

pub(super) struct VecSetupOutcome {
    pub backend: VecBackend,
    pub warning: Option<String>,
    pub retryable: bool,
}
pub(super) fn is_sqlite_busy_or_locked(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<rusqlite::Error>(),
        Some(rusqlite::Error::SqliteFailure(e, _))
            if matches!(
                e.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            )
    )
}
pub(super) fn configure_vec_extension(
    conn: &Connection,
    configured: Option<&Path>,
) -> VecSetupOutcome {
    let cosine = |warning: Option<String>, retryable: bool| VecSetupOutcome {
        backend: VecBackend::ExactCosine,
        warning,
        retryable,
    };
    let Some(path) = configured else {
        return cosine(None, false);
    };
    if path.as_os_str().is_empty() {
        return cosine(None, false);
    }
    if let Err(error) = validate_sqlite_vec_extension_path(path) {
        let message = format!("sqlite-vec extension rejected: {error}");
        warn!("{message}");
        return cosine(Some(message), false);
    }
    let load: rusqlite::Result<()> = unsafe {
        match conn.load_extension_enable() {
            Ok(()) => {
                let result = conn.load_extension(path, None);
                if let Err(error) = conn.load_extension_disable() {
                    warn!("failed to disable SQLite extension loading: {error}");
                }
                result
            }
            Err(error) => Err(error),
        }
    };
    if let Err(error) = load {
        let message = format!(
            "failed to load sqlite-vec extension {}: {error}",
            path.display()
        );
        warn!("{message}");
        return cosine(Some(message), false);
    }
    match setup_vec0(conn) {
        Ok(()) => VecSetupOutcome {
            backend: VecBackend::SqliteVec,
            warning: None,
            retryable: false,
        },
        Err(error) => {
            let retryable = is_sqlite_busy_or_locked(&error);
            let message = format!("sqlite-vec extension loaded but vec0 setup failed: {error}");
            warn!("{message}");
            cosine(Some(message), retryable)
        }
    }
}
fn reconcile_vec0(conn: &Connection) -> Result<()> {
    let existing: BTreeMap<String, Vec<u8>> = query_all(
        conn,
        "SELECT entity_id, embedding FROM ai_semantics_vec",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?
    .into_iter()
    .collect();
    let base = query_all(
        conn,
        "SELECT entity_id, dim, embedding_f32 FROM ai_semantics_embeddings ORDER BY entity_id",
        [],
        |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, Vec<u8>>(2)?,
            ))
        },
    )?;
    let mut compatible = BTreeMap::new();
    for (id, dim, bytes) in base {
        if dim == VEC0_DIMENSION as i64 && bytes.len() == VEC0_DIMENSION * 4 {
            compatible.insert(id, bytes);
        }
    }
    for id in existing.keys() {
        if !compatible.contains_key(id) {
            vec0_delete_conn(conn, id)?;
        }
    }
    for (id, bytes) in &compatible {
        if existing.get(id) != Some(bytes) {
            vec0_upsert_conn(conn, id, bytes)?;
        }
    }
    Ok(())
}
fn setup_vec0(conn: &Connection) -> Result<()> {
    let kind: Option<String> = query_all(
        conn,
        "SELECT type FROM pragma_table_list WHERE schema = 'main' AND name = 'ai_semantics_vec'",
        [],
        |r| r.get(0),
    )?
    .into_iter()
    .next();
    if let Some(kind) = kind {
        if !kind.eq_ignore_ascii_case("virtual") {
            bail!("incompatible ai_semantics_vec schema: not a virtual table");
        }
        let _check = conn.prepare(
            "SELECT entity_id, embedding FROM ai_semantics_vec \
             WHERE embedding MATCH ?1 AND k = ?2 LIMIT 0",
        )?;
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    tx.execute_batch(&format!(
        "CREATE VIRTUAL TABLE IF NOT EXISTS ai_semantics_vec USING vec0(entity_id TEXT PRIMARY KEY, embedding float[{}]);",
        VEC0_DIMENSION
    ))?;
    reconcile_vec0(&tx)?;
    tx.commit()?;
    Ok(())
}
pub(super) fn try_setup_vec0_nonblocking(conn: &Connection) -> Result<()> {
    let timeout: i64 = conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
    conn.busy_timeout(Duration::from_millis(0))?;
    let result = setup_vec0(conn);
    let ms = u64::try_from(timeout).unwrap_or(0);
    if let Err(error) = conn.busy_timeout(Duration::from_millis(ms)) {
        warn!("failed to restore SQLite busy_timeout: {error}");
    }
    result
}
pub(super) fn vec0_upsert_conn(
    conn: &Connection,
    entity_id: &str,
    bytes: &[u8],
) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM ai_semantics_vec WHERE entity_id = ?1",
        params![entity_id],
    )?;
    conn.execute(
        "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
        params![entity_id, bytes],
    )?;
    Ok(())
}
pub(super) fn vec0_delete_conn(conn: &Connection, entity_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM ai_semantics_vec WHERE entity_id = ?1",
        params![entity_id],
    )?;
    Ok(())
}
pub(super) struct Vec0Candidate {
    pub entity_id: String,
    pub distance: f64,
}
const VEC0_L2_RELATIVE_ERROR: f64 = 1e-3;
const VEC0_COSINE_F32_ULP: f64 = f32::EPSILON as f64;
fn vec0_distance_cutoff(boundary_distance: f64) -> f64 {
    let boundary = if boundary_distance.is_finite() {
        boundary_distance.max(0.0)
    } else {
        0.0
    };
    let relative = VEC0_L2_RELATIVE_ERROR;
    let max_cosine_distance_sq = (boundary / (1.0 - relative)).powi(2);
    let max_true_distance_sq = max_cosine_distance_sq + 2.0 * VEC0_COSINE_F32_ULP;
    max_true_distance_sq.sqrt() * (1.0 + relative)
}
pub(super) fn collect_vec0_candidates(
    total: usize,
    limit: usize,
    mut fetch: impl FnMut(usize) -> Result<Vec<Vec0Candidate>>,
) -> Result<Vec<Vec0Candidate>> {
    if total == 0 || limit == 0 {
        return Ok(Vec::new());
    }
    let mut k = (limit + 1).min(total);
    let mut rows = fetch(k)?;
    if rows.len() < k || k == total {
        return Ok(rows);
    }
    let cutoff = vec0_distance_cutoff(rows[limit - 1].distance);
    if rows[limit].distance > cutoff {
        rows.truncate(limit);
        return Ok(rows);
    }
    loop {
        if k >= total {
            return Ok(rows);
        }
        let next_k = k.saturating_mul(2).max(k + 1).min(total);
        rows = fetch(next_k)?;
        k = next_k;
        if rows.len() < k {
            return Ok(rows);
        }
        if let Some(offset) = rows[limit..]
            .iter()
            .position(|candidate| candidate.distance > cutoff)
        {
            rows.truncate(limit + offset);
            return Ok(rows);
        }
        if k >= total {
            return Ok(rows);
        }
    }
}
pub(super) fn vec0_search_k(
    conn: &Connection,
    query_bytes: &[u8],
    limit: usize,
) -> Result<Vec<Vec0Candidate>> {
    query_all(
        conn,
        "SELECT entity_id, distance FROM ai_semantics_vec WHERE embedding MATCH ?1 AND k = ?2 ORDER BY distance",
        params![query_bytes, limit as i64],
        |r| {
            Ok(Vec0Candidate {
                entity_id: r.get(0)?,
                distance: r.get(1)?,
            })
        },
    )
}
