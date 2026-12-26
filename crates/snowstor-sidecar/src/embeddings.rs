//! Deterministic local text embeddings and shared cosine similarity.
//!
//! No external embedding crate is required: text is tokenized into lowercase
//! alphanumeric words and feature-hashed (FNV-1a 64) into a fixed 128-dim
//! signed bag-of-words vector, then L2-normalized. Vectors are persisted as
//! little-endian `f32` blobs in `ai_semantics_embeddings.embedding_f32`.

use crate::error::{SidecarError, SidecarResult};

/// Model identifier stored in `ai_semantics_embeddings.model` for locally
/// generated deterministic embeddings.
pub const DETERMINISTIC_EMBEDDING_MODEL: &str = "snowstor-deterministic-hash-v1";
/// Fixed dimension of deterministic embeddings.
pub const DETERMINISTIC_EMBEDDING_DIM: usize = 128;

/// Produce a deterministic, L2-normalized embedding for `text`.
///
/// The same text always yields the exact same vector on every platform and
/// process. Empty/punctuation-only text yields the all-zero vector.
pub fn embed_text(text: &str) -> Vec<f32> {
    let mut vector = vec![0.0f32; DETERMINISTIC_EMBEDDING_DIM];
    for token in tokenize(text) {
        let hash = fnv1a64(token.as_bytes());
        let index = (hash % DETERMINISTIC_EMBEDDING_DIM as u64) as usize;
        let sign = if (hash >> 63) & 1 == 0 { 1.0 } else { -1.0 };
        vector[index] += sign;
    }
    normalize_in_place(&mut vector);
    vector
}

/// Shared cosine similarity used by deterministic vector search and tests.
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

/// Validate and encode a vector as a little-endian `f32` blob.
pub fn encode_embedding_f32_le(values: &[f32]) -> SidecarResult<Vec<u8>> {
    validate_embedding_vector(values)?;
    let mut bytes = Vec::with_capacity(values.len() * 4);
    for value in values {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    Ok(bytes)
}

/// Decode a little-endian `f32` blob into a vector, validating dimensions.
pub fn decode_embedding_f32_le(bytes: &[u8]) -> SidecarResult<Vec<f32>> {
    if bytes.is_empty() || (bytes.len() & 3) != 0 {
        return Err(SidecarError::InvalidData(format!(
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
pub fn validate_embedding_vector(values: &[f32]) -> SidecarResult<()> {
    if values.is_empty() {
        return Err(SidecarError::InvalidData(
            "embedding vector must not be empty".to_string(),
        ));
    }
    if values.iter().any(|value| !value.is_finite()) {
        return Err(SidecarError::InvalidData(
            "embedding vector must contain only finite values".to_string(),
        ));
    }
    Ok(())
}

fn tokenize(text: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    for character in text.chars() {
        if character.is_alphanumeric() {
            for lower in character.to_lowercase() {
                current.push(lower);
            }
        } else if !current.is_empty() {
            tokens.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn normalize_in_place(vector: &mut [f32]) {
    let norm = vector
        .iter()
        .map(|value| f64::from(*value) * f64::from(*value))
        .sum::<f64>()
        .sqrt();
    if norm == 0.0 {
        return;
    }
    for value in vector.iter_mut() {
        *value = (f64::from(*value) / norm) as f32;
    }
}
