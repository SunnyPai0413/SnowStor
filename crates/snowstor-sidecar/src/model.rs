//! Serializable domain data transfer objects for the local SQLite sidecar.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use snowstor_core::{SnowPath, TreeKey};

use crate::error::SidecarError;

/// Input describing one passive ingestion cue to record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassiveCueInput {
    /// Content-addressed snow path the cue refers to.
    pub snow_path: SnowPath,
    /// Host that originally held the file.
    pub source_host: String,
    /// Absolute path of the file on the source host.
    pub original_abs_path: String,
    /// Minimum observed modification time in nanoseconds since the Unix epoch.
    pub mtime_min_ns: Option<i64>,
    /// Maximum observed modification time in nanoseconds since the Unix epoch.
    pub mtime_max_ns: Option<i64>,
    /// Timestamp at which the object was uploaded.
    pub uploaded_at: DateTime<Utc>,
    /// Total logical byte size represented by the cue.
    pub total_bytes: u64,
}

/// A persisted passive cue, including its assigned row identifier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PassiveCueRecord {
    /// SQLite `AUTOINCREMENT` row identifier.
    pub id: i64,
    /// Content-addressed snow path the cue refers to.
    pub snow_path: SnowPath,
    /// Host that originally held the file.
    pub source_host: String,
    /// Absolute path of the file on the source host.
    pub original_abs_path: String,
    /// Minimum observed modification time in nanoseconds since the Unix epoch.
    pub mtime_min_ns: Option<i64>,
    /// Maximum observed modification time in nanoseconds since the Unix epoch.
    pub mtime_max_ns: Option<i64>,
    /// Timestamp at which the object was uploaded.
    pub uploaded_at: DateTime<Utc>,
    /// Total logical byte size represented by the cue.
    pub total_bytes: u64,
}

/// A committed object tracked by the sidecar.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedObjectRecord {
    /// Content-addressed snow path of the committed object.
    pub snow_path: SnowPath,
    /// Display name of the committed object.
    pub name: String,
    /// Total logical byte size of the committed object.
    pub total_bytes: u64,
    /// Timestamp at which the object was committed.
    pub committed_at: DateTime<Utc>,
}

/// Reserved semantic processing state for a snow object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SemanticStatus {
    /// Not yet processed.
    Pending,
    /// Processed with low confidence; still eligible for the todo queue.
    LowConfidence,
    /// Processed and confirmed; excluded from the todo queue.
    Confirmed,
    /// Explicitly ignored; excluded from the todo queue.
    Ignored,
}

impl SemanticStatus {
    /// Return the canonical lowercase status string stored in SQLite.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::LowConfidence => "low_confidence",
            Self::Confirmed => "confirmed",
            Self::Ignored => "ignored",
        }
    }

    /// Return whether this status removes the object from the todo queue.
    pub fn is_processed(self) -> bool {
        matches!(self, Self::Confirmed | Self::Ignored)
    }
}

impl fmt::Display for SemanticStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SemanticStatus {
    type Err = SidecarError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "low_confidence" => Ok(Self::LowConfidence),
            "confirmed" => Ok(Self::Confirmed),
            "ignored" => Ok(Self::Ignored),
            other => Err(SidecarError::InvalidData(format!(
                "unknown semantic status {other:?}"
            ))),
        }
    }
}

/// Reserved semantic state row for a snow object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SemanticStateRecord {
    /// Content-addressed snow path the semantic state belongs to.
    pub snow_path: SnowPath,
    /// Current semantic processing status.
    pub status: SemanticStatus,
    /// Optional free-form description.
    pub description: Option<String>,
    /// Optional JSON-encoded tag list.
    pub tags_json: Option<String>,
    /// Optional confidence score.
    pub confidence: Option<f64>,
    /// Optional JSON-encoded sample cache.
    pub sample_cache_json: Option<String>,
    /// Timestamp at which this state row was last updated.
    pub updated_at: DateTime<Utc>,
}

/// A cached reverse mapping from a snow object to one location in an `FsTree`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CachedTreeLocation {
    /// Persisted tree key of the cached snapshot.
    pub tree_key: TreeKey,
    /// Virtual path inside the tree.
    pub virtual_path: String,
    /// Snow path stored at `virtual_path`.
    pub snow_path: SnowPath,
}
