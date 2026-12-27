//! Shared embedding validation, L2 normalization, encoding, and cosine
//! similarity.
//!
//! SnowStor does not generate embeddings: callers supply externally computed
//! vectors. Vectors are persisted as little-endian `f32` blobs in
//! `ai_semantics_embeddings.embedding_f32` and normalized before storage or
//! vector search so cosine similarity and vec0 L2 distance produce identical
//! rankings.

use crate::error::{DbError, DbResult};

/// Fixed embedding dimension of the optional `vec0` index.
///
/// This constant only describes the `ai_semantics_vec` virtual table
/// dimension; embeddings of other dimensions are stored in SQLite and searched
/// with exact cosine similarity.
pub const VEC0_DIMENSION: usize = 128;

/// Shared cosine similarity used by exact vector search and tests.
///
/// Returns `0.0` for empty, mismatched-dimension, zero-norm, or non-finite
/// vectors. Results are clamped to `[-1.0, 1.0]`.
pub fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.is_empty() || a.len() != b.len() {
        return 0.0;
    }
    let mut dot = 0.0f64;
    let mut norm_a = 0.0f64;
    let mut norm_b = 0.0f64;
    for (left, right) in a.iter().zip(b.iter()) {
        let left = f64::from(*left);
        let right = f64::from(*right);
        if !left.is_finite() || !right.is_finite() {
            return 0.0;
        }
        dot += left * right;
        norm_a += left * left;
        norm_b += right * right;
    }
    if norm_a == 0.0 || norm_b == 0.0 {
        return 0.0;
    }
    let value = dot / (norm_a.sqrt() * norm_b.sqrt());
    (value as f32).clamp(-1.0, 1.0)
}

/// Validate, L2-normalize, and return a copy of `values`.
///
/// Empty vectors, vectors containing `NaN`/`Inf`, and vectors whose L2 norm is
/// zero are rejected with [`DbError::InvalidData`].
pub fn normalize_embedding_f32(values: &[f32]) -> DbResult<Vec<f32>> {
    validate_embedding_vector(values)?;
    let norm = values
        .iter()
        .map(|value| f64::from(*value) * f64::from(*value))
        .sum::<f64>()
        .sqrt();
    if !norm.is_finite() || norm == 0.0 {
        return Err(DbError::InvalidData(
            "embedding vector must have a finite non-zero L2 norm".to_string(),
        ));
    }
    let normalized: Vec<f32> = values
        .iter()
        .map(|value| (f64::from(*value) / norm) as f32)
        .collect();
    if normalized.iter().any(|value| !value.is_finite()) {
        return Err(DbError::InvalidData(
            "normalized embedding vector contains non-finite values".to_string(),
        ));
    }
    Ok(normalized)
}

/// Validate and encode a vector as a little-endian `f32` blob.
pub fn encode_embedding_f32_le(values: &[f32]) -> DbResult<Vec<u8>> {
    validate_embedding_vector(values)?;
    let mut bytes = Vec::with_capacity(values.len() * 4);
    for value in values {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    Ok(bytes)
}

/// Decode a little-endian `f32` blob into a vector, validating dimensions.
pub fn decode_embedding_f32_le(bytes: &[u8]) -> DbResult<Vec<f32>> {
    if bytes.is_empty() || (bytes.len() & 3) != 0 {
        return Err(DbError::InvalidData(format!(
            "embedding blob length {} is not a positive multiple of 4",
            bytes.len()
        )));
    }
    let mut values = Vec::with_capacity(bytes.len() / 4);
    let mut index = 0usize;
    while index < bytes.len() {
        let chunk = &bytes[index..index + 4];
        values.push(f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]));
        index += 4;
    }
    validate_embedding_vector(&values)?;
    Ok(values)
}

/// Reject empty, non-finite vectors.
pub fn validate_embedding_vector(values: &[f32]) -> DbResult<()> {
    if values.is_empty() {
        return Err(DbError::InvalidData(
            "embedding vector must not be empty".to_string(),
        ));
    }
    if values.iter().any(|value| !value.is_finite()) {
        return Err(DbError::InvalidData(
            "embedding vector must contain only finite values".to_string(),
        ));
    }
    Ok(())
}
