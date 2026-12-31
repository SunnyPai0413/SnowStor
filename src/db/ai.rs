//! AI 文字语义（FTS5 全文搜索）、外部向量存储与纯 Rust 精确余弦 Top-K 检索。
//! - 管什么：存 AI 生成的描述/标签和外部导入的归一化 f32 向量，提供全文搜索和 Top-K 相似度排序。
//! - 会改哪里：读写 SQLite 语义、FTS 和向量表，更新实体同步序号及清除墓碑。
//! - 绝不会碰什么：不内置假向量生成器，也不动态加载任何外部 `.so` 插件，为下一阶段对接独立外部向量库留好干净数据接口。
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use anyhow::{anyhow, ensure, Result};
use chrono::Utc;
use rusqlite::{params, Connection, Row};

use super::{
    decode_entity_row, entity_exists_conn, format_ts, query_all, query_opt, timestamp, MetaDb,
};
use crate::model::{
    clamp_search_limit, AiSemanticEmbeddingRecord, AiSemanticInput, AiSemanticRecord,
    AiSemanticStatus, EntityRecord, SemanticSearchResult, VectorSearchHit, VectorSearchResult,
};

const SELECT_SEMANTIC_SQL: &str =
    "SELECT entity_id, description, tags_json, status, model, updated_at \
     FROM ai_semantics WHERE entity_id = ?1";
const UPSERT_SEMANTIC_SQL: &str = "INSERT INTO ai_semantics (entity_id, description, tags_json, status, model, updated_at) \
     VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(entity_id) DO UPDATE SET description = excluded.description, \
     tags_json = excluded.tags_json, status = excluded.status, model = excluded.model, updated_at = excluded.updated_at";

fn warn_skip(entity_id: &str, reason: &str) {
    crate::warn_log(&format!("skipping embedding for {entity_id}: {reason}"));
}

// --- 纯 Rust 向量校验、L2 归一化与小端序 f32 编解码 ---

/// 严格校验向量非空、不含 NaN/Inf、且 L2 范数大于 0，写入和读库解码都会过这道关。
pub fn validate_embedding_vector(values: &[f32]) -> Result<()> {
    ensure!(!values.is_empty(), "embedding vector must not be empty");
    ensure!(
        values.iter().all(|v| v.is_finite()),
        "embedding vector values must be finite"
    );
    let norm_sq: f64 = values.iter().map(|&v| f64::from(v) * f64::from(v)).sum();
    ensure!(
        norm_sq.is_finite() && norm_sq > 0.0,
        "embedding vector requires a non-zero finite L2 norm"
    );
    Ok(())
}

pub fn normalize_embedding_f32(values: &[f32]) -> Result<Vec<f32>> {
    validate_embedding_vector(values)?;
    let norm = values
        .iter()
        .map(|&v| f64::from(v) * f64::from(v))
        .sum::<f64>()
        .sqrt();
    let out: Vec<f32> = values
        .iter()
        .map(|&v| (f64::from(v) / norm) as f32)
        .collect();
    ensure!(
        out.iter().all(|v| v.is_finite()),
        "normalized embedding vector must be finite"
    );
    Ok(out)
}

pub fn encode_embedding_f32_le(values: &[f32]) -> Result<Vec<u8>> {
    validate_embedding_vector(values)?;
    let mut out = Vec::with_capacity(values.len() * 4);
    for &v in values {
        out.extend_from_slice(&v.to_le_bytes());
    }
    Ok(out)
}

pub fn decode_embedding_f32_le(bytes: &[u8], expected_dim: usize) -> Result<Vec<f32>> {
    ensure!(expected_dim > 0, "embedding dimension must be > 0");
    let expected_len = expected_dim
        .checked_mul(4)
        .ok_or_else(|| anyhow!("embedding dimension overflow: {expected_dim}"))?;
    ensure!(
        bytes.len() == expected_len,
        "embedding blob length {} does not match expected dimension {expected_dim} ({expected_len} bytes)",
        bytes.len()
    );
    let values: Vec<f32> = bytes
        .chunks_exact(4)
        .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
        .collect();
    validate_embedding_vector(&values)?;
    Ok(values)
}

pub fn cosine_similarity(a: &[f32], b: &[f32]) -> Result<f32> {
    ensure!(
        !a.is_empty() && a.len() == b.len(),
        "cosine similarity requires non-empty vectors of equal dimension (got {} and {})",
        a.len(),
        b.len()
    );
    let (mut dot, mut norm_a, mut norm_b) = (0.0f64, 0.0f64, 0.0f64);
    for (&x, &y) in a.iter().zip(b) {
        ensure!(
            x.is_finite() && y.is_finite(),
            "cosine similarity requires finite vector values"
        );
        let (x, y) = (f64::from(x), f64::from(y));
        dot += x * y;
        norm_a += x * x;
        norm_b += y * y;
    }
    let denom = norm_a.sqrt() * norm_b.sqrt();
    ensure!(
        denom.is_finite() && denom > 0.0,
        "cosine similarity requires non-zero finite L2 norms"
    );
    let score = dot / denom;
    ensure!(
        score.is_finite(),
        "cosine similarity produced a non-finite score"
    );
    Ok((score as f32).clamp(-1.0, 1.0))
}

// --- AI 文本语义与 FTS5 全文检索 ---

fn select_semantic(row: &Row<'_>) -> Result<AiSemanticRecord> {
    Ok(AiSemanticRecord {
        entity_id: row.get(0)?,
        description: row.get(1)?,
        tags_json: row.get(2)?,
        status: row.get_ref(3)?.as_str()?.parse()?,
        model: row.get(4)?,
        updated_at: timestamp(row, 5)?,
    })
}

pub(crate) fn validate_tags_json(tags_json: Option<&str>) -> Result<()> {
    let Some(raw) = tags_json else { return Ok(()) };
    let value: serde_json::Value = serde_json::from_str(raw)
        .map_err(|err| anyhow!("invalid tags_json: must be valid JSON: {err}"))?;
    ensure!(value.is_array(), "invalid tags_json: must be a JSON array");
    Ok(())
}

pub(super) fn get_ai_semantics_conn(
    conn: &Connection,
    entity_id: &str,
) -> Result<Option<AiSemanticRecord>> {
    query_opt(conn, SELECT_SEMANTIC_SQL, [entity_id], select_semantic)
}

pub(super) fn upsert_semantic_conn(conn: &Connection, record: &AiSemanticRecord) -> Result<()> {
    conn.execute(
        UPSERT_SEMANTIC_SQL,
        params![
            record.entity_id,
            record.description,
            record.tags_json,
            record.status.as_str(),
            record.model,
            format_ts(record.updated_at)
        ],
    )?;
    Ok(())
}

fn save_semantic(
    tx: &rusqlite::Transaction<'_>,
    input: AiSemanticInput,
) -> Result<AiSemanticRecord> {
    validate_tags_json(input.tags_json.as_deref())?;
    ensure!(
        entity_exists_conn(tx, &input.entity_id)?,
        "not found: entity {}",
        input.entity_id
    );
    let record = AiSemanticRecord {
        entity_id: input.entity_id,
        description: input.description,
        tags_json: input.tags_json,
        status: input.status,
        model: input.model,
        updated_at: Utc::now(),
    };
    upsert_semantic_conn(tx, &record)?;
    super::mark_entity_tx(tx, &record.entity_id)?;
    Ok(record)
}

pub(super) fn upsert_embedding_conn(
    conn: &Connection,
    v: &AiSemanticEmbeddingRecord,
) -> Result<()> {
    conn.execute(
        "INSERT INTO ai_semantics_embeddings(entity_id,model,dim,embedding_f32,updated_at)
         VALUES (?1,?2,?3,?4,?5) ON CONFLICT(entity_id) DO UPDATE SET model=excluded.model,
         dim=excluded.dim,embedding_f32=excluded.embedding_f32,updated_at=excluded.updated_at",
        params![
            v.entity_id,
            v.model,
            v.dim,
            encode_embedding_f32_le(&v.embedding)?,
            format_ts(v.updated_at)
        ],
    )?;
    Ok(())
}

impl MetaDb {
    pub fn list_ai_pending(&self, limit: Option<usize>) -> Result<Vec<EntityRecord>> {
        let effective_limit = clamp_search_limit(limit);
        self.with_conn(|conn| {
            query_all(
                conn,
                "SELECT e.id, e.kind, e.blob_hash, e.meta_json, e.created_at, e.updated_at \
                 FROM entities e LEFT JOIN ai_semantics s ON s.entity_id = e.id \
                 WHERE s.entity_id IS NULL OR s.status = 'pending' ORDER BY e.id LIMIT ?1",
                params![effective_limit as i64],
                |row| decode_entity_row(row, 0),
            )
        })
    }

    pub fn upsert_ai_semantics(&self, input: AiSemanticInput) -> Result<AiSemanticRecord> {
        self.with_tx(|tx| save_semantic(tx, input))
    }

    pub fn patch_ai_semantics(
        &self,
        entity_id: &str,
        description: Option<String>,
        tags_json: Option<String>,
        status: Option<AiSemanticStatus>,
        model: Option<String>,
    ) -> Result<AiSemanticRecord> {
        self.with_tx(|tx| {
            let old = get_ai_semantics_conn(tx, entity_id)?;
            save_semantic(
                tx,
                AiSemanticInput {
                    entity_id: entity_id.to_owned(),
                    description: description.or_else(|| old.as_ref()?.description.clone()),
                    tags_json: tags_json.or_else(|| old.as_ref()?.tags_json.clone()),
                    status: status.unwrap_or_else(|| {
                        old.as_ref().map_or(AiSemanticStatus::Pending, |r| r.status)
                    }),
                    model: model.or_else(|| old?.model),
                },
            )
        })
    }

    pub fn get_ai_semantics(&self, entity_id: &str) -> Result<Option<AiSemanticRecord>> {
        self.with_conn(|conn| get_ai_semantics_conn(conn, entity_id))
    }

    pub fn clear_ai_semantics(&self, entity_id: &str) -> Result<bool> {
        self.with_tx(|tx| {
            let seen = super::business::ai_observed(tx, entity_id)?;
            let semantics = tx.execute(
                "DELETE FROM ai_semantics WHERE entity_id = ?1",
                params![entity_id],
            )?;
            let embeddings = tx.execute(
                "DELETE FROM ai_semantics_embeddings WHERE entity_id = ?1",
                params![entity_id],
            )?;
            if semantics + embeddings > 0 {
                super::business::record_delete(tx, "ai", entity_id, "", seen)?;
            }
            Ok(semantics > 0 || embeddings > 0)
        })
    }

    /// FTS5 全文检索：把用户输入按空白切词并转义双引号，避免引号/减号等 FTS5 语法字符把查询搞报错，按 `bm25` 相关性排序。
    pub fn search_semantics(
        &self,
        query: &str,
        limit: Option<usize>,
    ) -> Result<SemanticSearchResult> {
        let trimmed = query.trim();
        ensure!(!trimmed.is_empty(), "search query must not be empty");
        let effective_limit = clamp_search_limit(limit);
        let match_query = trimmed
            .split_whitespace()
            .map(|token| format!("\"{}\"", token.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(" ");
        self.with_conn(|conn| {
            let results = query_all(
                conn,
                "SELECT s.entity_id, s.description, s.tags_json, s.status, s.model, s.updated_at \
                 FROM ai_semantics_fts JOIN ai_semantics s ON s.entity_id = ai_semantics_fts.entity_id \
                 WHERE ai_semantics_fts MATCH ?1 ORDER BY bm25(ai_semantics_fts), s.entity_id LIMIT ?2",
                params![match_query, effective_limit as i64],
                select_semantic,
            )?;
            Ok(SemanticSearchResult { limit: effective_limit, results })
        })
    }

    // --- 外部向量存取与精确余弦 Top-K 检索 ---

    /// 导入单条外部向量：核对实体存在和 `[ai].embedding_dim`（若配置），做 L2 归一化后以小端 f32 存入 `ai_semantics_embeddings`。
    pub fn set_ai_embedding(
        &self,
        entity_id: &str,
        model: &str,
        values: &[f32],
    ) -> Result<AiSemanticEmbeddingRecord> {
        let model = model.trim();
        ensure!(!model.is_empty(), "embedding model must not be empty");
        if let Some(expected) = self.configured_embedding_dim {
            ensure!(
                values.len() == expected,
                "embedding dimension mismatch: got {}, configured ai.embedding_dim is {expected}",
                values.len()
            );
        }
        let record = AiSemanticEmbeddingRecord {
            entity_id: entity_id.to_string(),
            model: model.to_string(),
            dim: values.len(),
            embedding: normalize_embedding_f32(values)?,
            updated_at: Utc::now(),
        };
        self.with_tx(|tx| {
            ensure!(
                entity_exists_conn(tx, entity_id)?,
                "not found: entity {entity_id}"
            );
            upsert_embedding_conn(tx, &record)?;
            super::mark_entity_tx(tx, entity_id)
        })?;
        Ok(record)
    }

    pub fn get_ai_embedding(&self, entity_id: &str) -> Result<Option<AiSemanticEmbeddingRecord>> {
        self.with_conn(|conn| get_ai_embedding_conn(conn, entity_id))
    }

    /// 纯 Rust 精确余弦相似度检索（无外部插件依赖）：
    /// 1. 校验查询向量维度并 L2 归一化，用单次 `LEFT JOIN` 流式遍历全部已存向量。
    /// 2. 遇到维度不匹配、损坏字节或零范数记录时只打 `warn_log` 并跳过，不让单条坏数据拖垮整次检索。
    /// 3. 用容量上限为 `limit` 的最小堆（`BinaryHeap<Reverse<RankedHit>>`）维持 `O(N log K)` Top-K，最后按分数降序、同分 `entity_id` 升序稳定输出。
    pub fn vec_search(
        &self,
        query_vec: &[f32],
        limit: Option<usize>,
    ) -> Result<VectorSearchResult> {
        let effective_limit = clamp_search_limit(limit);
        if let Some(expected) = self.configured_embedding_dim {
            ensure!(
                query_vec.len() == expected,
                "query vector dimension mismatch: got {}, configured ai.embedding_dim is {expected}",
                query_vec.len()
            );
        }
        let query = normalize_embedding_f32(query_vec)?;
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT e.entity_id, e.model, e.dim, e.embedding_f32, s.description, s.tags_json, s.status, s.model \
             FROM ai_semantics_embeddings e LEFT JOIN ai_semantics s ON s.entity_id = e.entity_id",
        )?;
        let mut rows = stmt.query([])?;
        let mut heap: BinaryHeap<Reverse<RankedHit>> = BinaryHeap::with_capacity(effective_limit);
        while let Some(row) = rows.next()? {
            let entity_id: String = row.get(0)?;
            let embedding_model: String = row.get(1)?;
            let declared_dim: i64 = row.get(2)?;
            let raw_bytes: Vec<u8> = row.get(3)?;
            let description: Option<String> = row.get(4)?;
            let tags_json: Option<String> = row.get(5)?;
            let raw_status: Option<String> = row.get(6)?;
            let semantic_model: Option<String> = row.get(7)?;

            if declared_dim <= 0 || usize::try_from(declared_dim).ok() != Some(query.len()) {
                warn_skip(
                    &entity_id,
                    &format!(
                        "declared dim {declared_dim} does not match query dim {}",
                        query.len()
                    ),
                );
                continue;
            }
            let embedding = match decode_embedding_f32_le(&raw_bytes, query.len()) {
                Ok(values) => values,
                Err(err) => {
                    warn_skip(&entity_id, &format!("corrupt embedding: {err}"));
                    continue;
                }
            };
            let status = match raw_status
                .as_deref()
                .map(str::parse::<AiSemanticStatus>)
                .transpose()
            {
                Ok(parsed) => parsed,
                Err(err) => {
                    warn_skip(&entity_id, &format!("corrupt ai_semantics status: {err}"));
                    continue;
                }
            };
            let score = match cosine_similarity(&query, &embedding) {
                Ok(score) if score.is_finite() => score,
                Ok(_) => {
                    warn_skip(&entity_id, "non-finite similarity score");
                    continue;
                }
                Err(err) => {
                    warn_skip(&entity_id, &err.to_string());
                    continue;
                }
            };
            let ranked = RankedHit(VectorSearchHit {
                entity_id,
                description,
                tags_json,
                status,
                model: semantic_model.or_else(|| Some(embedding_model.clone())),
                embedding_model,
                score,
            });
            if heap.len() < effective_limit {
                heap.push(Reverse(ranked));
            } else if matches!(heap.peek(), Some(Reverse(worst)) if ranked.cmp(worst) == Ordering::Greater)
            {
                heap.pop();
                heap.push(Reverse(ranked));
            }
        }
        let mut results: Vec<VectorSearchHit> = heap.into_iter().map(|Reverse(r)| r.0).collect();
        results.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.entity_id.cmp(&b.entity_id))
        });
        Ok(VectorSearchResult {
            limit: effective_limit,
            results,
        })
    }
}

/// Top-K 排序包装：更优命中更大（分数高优先，同分时 `entity_id` 字典序靠前优先），配合 `Reverse` 构成小根堆淘汰最差项。
struct RankedHit(VectorSearchHit);
impl PartialEq for RankedHit {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for RankedHit {}
impl Ord for RankedHit {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .score
            .total_cmp(&other.0.score)
            .then_with(|| other.0.entity_id.cmp(&self.0.entity_id))
    }
}
impl PartialOrd for RankedHit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub(super) fn get_ai_embedding_conn(
    conn: &Connection,
    entity_id: &str,
) -> Result<Option<AiSemanticEmbeddingRecord>> {
    query_opt(
        conn,
        "SELECT model, dim, embedding_f32, updated_at FROM ai_semantics_embeddings WHERE entity_id=?1",
        [entity_id],
        |row| {
            let dim = row.get(1)?;
            Ok(AiSemanticEmbeddingRecord {
                entity_id: entity_id.to_owned(),
                model: row.get(0)?,
                dim,
                embedding: decode_embedding_f32_le(row.get_ref(2)?.as_blob()?, dim)?,
                updated_at: timestamp(row,3)?,
            })
        },
    )
}
