//! Thread-safe local SQLite sidecar database handle.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::str::FromStr;
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use snowstor_core::{FsTree, SnowPath, TreeKey};

use crate::error::{SidecarError, SidecarResult};
use crate::model::{
    CachedTreeLocation, CommittedObjectRecord, PassiveCueInput, PassiveCueRecord,
    SemanticStateRecord, SemanticStatus,
};

/// Idempotent DDL for all sidecar tables and indexes from `docs/SPEC-v0.1.md` §7.
const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS passive_cues (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    snow_path TEXT NOT NULL,
    source_host TEXT NOT NULL,
    original_abs_path TEXT NOT NULL,
    mtime_min_ns INTEGER,
    mtime_max_ns INTEGER,
    uploaded_at TEXT NOT NULL,
    total_bytes INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_passive_cues_snow_path
    ON passive_cues (snow_path);

CREATE TABLE IF NOT EXISTS committed_objects (
    snow_path TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    total_bytes INTEGER NOT NULL,
    committed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS semantic_state (
    snow_path TEXT PRIMARY KEY,
    status TEXT NOT NULL CHECK(status IN ('pending', 'low_confidence', 'confirmed', 'ignored')),
    description TEXT,
    tags_json TEXT,
    confidence REAL,
    sample_cache_json TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fs_tree_cache (
    tree_key TEXT NOT NULL,
    virtual_path TEXT NOT NULL,
    snow_path TEXT NOT NULL,
    PRIMARY KEY (tree_key, virtual_path)
);

CREATE INDEX IF NOT EXISTS idx_fs_tree_cache_snow_path
    ON fs_tree_cache (snow_path);

CREATE TABLE IF NOT EXISTS cached_trees (
    tree_key TEXT PRIMARY KEY,
    cached_at TEXT NOT NULL
);
"#;

/// Actual SQLite pragma values observed on a live sidecar connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlitePragmaStatus {
    /// Current `PRAGMA journal_mode` value (for example `"wal"`).
    pub journal_mode: String,
    /// Current `PRAGMA synchronous` integer value (`2` means `FULL`).
    pub synchronous: i64,
}

/// A cheaply cloneable, thread-safe handle to the local SQLite sidecar.
///
/// The underlying `rusqlite::Connection` is guarded by a process-local
/// `std::sync::Mutex`, allowing async API handlers and CLI code to share one
/// database handle safely.
#[derive(Clone)]
pub struct SidecarDb {
    conn: Arc<Mutex<Connection>>,
}

impl std::fmt::Debug for SidecarDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SidecarDb").finish_non_exhaustive()
    }
}

impl SidecarDb {
    /// Open (or create) the sidecar SQLite database at `path`.
    ///
    /// Parent directories are created when necessary. The connection enables
    /// WAL journaling, `synchronous = FULL`, foreign keys, and a 5 second busy
    /// timeout before idempotently initializing the sidecar schema.
    pub fn open(path: impl AsRef<Path>) -> SidecarResult<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.pragma_update(None, "busy_timeout", 5000)?;
        initialize_schema(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Open an in-memory sidecar database (primarily for tests).
    ///
    /// Enables `synchronous = FULL` and foreign keys, then initializes the
    /// sidecar schema. In-memory SQLite databases use the `"memory"` journal
    /// mode, so WAL is intentionally not requested here.
    pub fn open_in_memory() -> SidecarResult<Self> {
        let conn = Connection::open_in_memory()?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        initialize_schema(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    /// Return the actual `journal_mode` and `synchronous` pragma values.
    pub fn pragma_status(&self) -> SidecarResult<SqlitePragmaStatus> {
        let conn = self.lock()?;
        let journal_mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
        let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
        Ok(SqlitePragmaStatus {
            journal_mode,
            synchronous,
        })
    }

    /// Record one passive ingestion cue and return its generated row id.
    pub fn record_passive_cue(&self, input: &PassiveCueInput) -> SidecarResult<i64> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO passive_cues (
                snow_path,
                source_host,
                original_abs_path,
                mtime_min_ns,
                mtime_max_ns,
                uploaded_at,
                total_bytes
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                input.snow_path.as_str(),
                input.source_host.as_str(),
                input.original_abs_path.as_str(),
                input.mtime_min_ns,
                input.mtime_max_ns,
                format_timestamp(input.uploaded_at),
                u64_to_i64(input.total_bytes)?,
            ],
        )?;
        Ok(conn.last_insert_rowid())
    }

    /// List all passive cues for `snow_path` in insertion order.
    pub fn list_passive_cues(&self, snow_path: &SnowPath) -> SidecarResult<Vec<PassiveCueRecord>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT
                id,
                snow_path,
                source_host,
                original_abs_path,
                mtime_min_ns,
                mtime_max_ns,
                uploaded_at,
                total_bytes
             FROM passive_cues
             WHERE snow_path = ?1
             ORDER BY id ASC",
        )?;
        let rows = stmt.query_map(params![snow_path.as_str()], |row| {
            Ok(PassiveCueRow {
                id: row.get(0)?,
                snow_path: row.get(1)?,
                source_host: row.get(2)?,
                original_abs_path: row.get(3)?,
                mtime_min_ns: row.get(4)?,
                mtime_max_ns: row.get(5)?,
                uploaded_at: row.get(6)?,
                total_bytes: row.get(7)?,
            })
        })?;

        let mut records = Vec::new();
        for row in rows {
            let row = row?;
            records.push(PassiveCueRecord {
                id: row.id,
                snow_path: SnowPath::parse(&row.snow_path)?,
                source_host: row.source_host,
                original_abs_path: row.original_abs_path,
                mtime_min_ns: row.mtime_min_ns,
                mtime_max_ns: row.mtime_max_ns,
                uploaded_at: parse_timestamp(&row.uploaded_at)?,
                total_bytes: i64_to_u64(row.total_bytes)?,
            });
        }
        Ok(records)
    }

    /// Insert or update a committed object record keyed by `snow_path`.
    pub fn record_committed_object(&self, record: &CommittedObjectRecord) -> SidecarResult<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO committed_objects (snow_path, name, total_bytes, committed_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(snow_path) DO UPDATE SET
                name = excluded.name,
                total_bytes = excluded.total_bytes,
                committed_at = excluded.committed_at",
            params![
                record.snow_path.as_str(),
                record.name.as_str(),
                u64_to_i64(record.total_bytes)?,
                format_timestamp(record.committed_at),
            ],
        )?;
        Ok(())
    }

    /// List all committed objects ordered by snow path.
    pub fn list_committed_objects(&self) -> SidecarResult<Vec<CommittedObjectRecord>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT snow_path, name, total_bytes, committed_at
             FROM committed_objects
             ORDER BY snow_path ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(CommittedObjectRow {
                snow_path: row.get(0)?,
                name: row.get(1)?,
                total_bytes: row.get(2)?,
                committed_at: row.get(3)?,
            })
        })?;

        let mut records = Vec::new();
        for row in rows {
            let row = row?;
            records.push(CommittedObjectRecord {
                snow_path: SnowPath::parse(&row.snow_path)?,
                name: row.name,
                total_bytes: i64_to_u64(row.total_bytes)?,
                committed_at: parse_timestamp(&row.committed_at)?,
            });
        }
        Ok(records)
    }

    /// Insert or update semantic state keyed by `snow_path`.
    pub fn upsert_semantic_state(&self, record: &SemanticStateRecord) -> SidecarResult<()> {
        let conn = self.lock()?;
        conn.execute(
            "INSERT INTO semantic_state (
                snow_path,
                status,
                description,
                tags_json,
                confidence,
                sample_cache_json,
                updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(snow_path) DO UPDATE SET
                status = excluded.status,
                description = excluded.description,
                tags_json = excluded.tags_json,
                confidence = excluded.confidence,
                sample_cache_json = excluded.sample_cache_json,
                updated_at = excluded.updated_at",
            params![
                record.snow_path.as_str(),
                record.status.as_str(),
                record.description.as_deref(),
                record.tags_json.as_deref(),
                record.confidence,
                record.sample_cache_json.as_deref(),
                format_timestamp(record.updated_at),
            ],
        )?;
        Ok(())
    }

    /// Fetch the semantic state for `snow_path`, if present.
    pub fn get_semantic_state(
        &self,
        snow_path: &SnowPath,
    ) -> SidecarResult<Option<SemanticStateRecord>> {
        let conn = self.lock()?;
        let row = conn
            .query_row(
                "SELECT
                    snow_path,
                    status,
                    description,
                    tags_json,
                    confidence,
                    sample_cache_json,
                    updated_at
                 FROM semantic_state
                 WHERE snow_path = ?1",
                params![snow_path.as_str()],
                |row| {
                    Ok(SemanticStateRow {
                        snow_path: row.get(0)?,
                        status: row.get(1)?,
                        description: row.get(2)?,
                        tags_json: row.get(3)?,
                        confidence: row.get(4)?,
                        sample_cache_json: row.get(5)?,
                        updated_at: row.get(6)?,
                    })
                },
            )
            .optional()?;

        let Some(row) = row else {
            return Ok(None);
        };
        Ok(Some(SemanticStateRecord {
            snow_path: SnowPath::parse(&row.snow_path)?,
            status: SemanticStatus::from_str(&row.status)?,
            description: row.description,
            tags_json: row.tags_json,
            confidence: row.confidence,
            sample_cache_json: row.sample_cache_json,
            updated_at: parse_timestamp(&row.updated_at)?,
        }))
    }

    /// Compute the sidecar todo queue from the current live `SnowPath` set.
    ///
    /// Returns `live_snow_paths - { snow_path in semantic_state where status IN
    /// ('confirmed', 'ignored') }`, sorted ascending. Objects absent from
    /// `live_snow_paths` (for example, GC'd objects) never appear, and no
    /// external message queue is required.
    pub fn compute_todo_queue(
        &self,
        live_snow_paths: &BTreeSet<SnowPath>,
    ) -> SidecarResult<Vec<SnowPath>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT snow_path
             FROM semantic_state
             WHERE status IN ('confirmed', 'ignored')",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;

        let mut processed = BTreeSet::new();
        for row in rows {
            processed.insert(SnowPath::parse(&row?)?);
        }
        drop(stmt);
        drop(conn);

        Ok(live_snow_paths
            .iter()
            .filter(|snow_path| !processed.contains(*snow_path))
            .cloned()
            .collect())
    }

    /// Atomically replace all cached rows for `tree_key` with the entries of `tree`.
    ///
    /// Records `tree_key` in `cached_trees` inside the same transaction so even
    /// an empty tree is known to be cached. Returns the number of cached
    /// virtual-path mappings written.
    pub fn cache_fs_tree(&self, tree_key: &TreeKey, tree: &FsTree) -> SidecarResult<usize> {
        let mut conn = self.lock()?;
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM fs_tree_cache WHERE tree_key = ?1",
            params![tree_key.as_str()],
        )?;

        let cached = tree.entries.len();
        {
            let mut stmt = tx.prepare(
                "INSERT INTO fs_tree_cache (tree_key, virtual_path, snow_path)
                 VALUES (?1, ?2, ?3)",
            )?;
            for (virtual_path, snow_path) in &tree.entries {
                stmt.execute(params![
                    tree_key.as_str(),
                    virtual_path.as_str(),
                    snow_path.as_str(),
                ])?;
            }
        }
        tx.execute(
            "INSERT INTO cached_trees (tree_key, cached_at)
             VALUES (?1, ?2)
             ON CONFLICT(tree_key) DO UPDATE SET cached_at = excluded.cached_at",
            params![tree_key.as_str(), format_timestamp(Utc::now())],
        )?;
        tx.commit()?;
        Ok(cached)
    }

    /// Return whether `tree_key` has already been cached locally.
    ///
    /// Consults both the `cached_trees` marker table (so empty trees are
    /// reported as cached) and `fs_tree_cache` for compatibility with existing
    /// databases.
    pub fn has_cached_tree(&self, tree_key: &TreeKey) -> SidecarResult<bool> {
        let conn = self.lock()?;
        let exists: i64 = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM cached_trees WHERE tree_key = ?1)",
            params![tree_key.as_str()],
            |row| row.get(0),
        )?;
        if exists != 0 {
            return Ok(true);
        }
        let exists: i64 = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM fs_tree_cache WHERE tree_key = ?1)",
            params![tree_key.as_str()],
            |row| row.get(0),
        )?;
        Ok(exists != 0)
    }

    /// List all cached tree keys in deterministic ascending order.
    pub fn list_cached_tree_keys(&self) -> SidecarResult<Vec<TreeKey>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT tree_key FROM cached_trees
             UNION
             SELECT DISTINCT tree_key FROM fs_tree_cache
             ORDER BY tree_key ASC",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut keys = Vec::new();
        for row in rows {
            keys.push(TreeKey::parse(&row?)?);
        }
        Ok(keys)
    }

    /// Reverse-lookup all cached tree locations that reference `snow_path`.
    ///
    /// Results are ordered deterministically by `tree_key` then `virtual_path`.
    pub fn lookup_trees_for_object(
        &self,
        snow_path: &SnowPath,
    ) -> SidecarResult<Vec<CachedTreeLocation>> {
        let conn = self.lock()?;
        let mut stmt = conn.prepare(
            "SELECT tree_key, virtual_path, snow_path
             FROM fs_tree_cache
             WHERE snow_path = ?1
             ORDER BY tree_key ASC, virtual_path ASC",
        )?;
        let rows = stmt.query_map(params![snow_path.as_str()], |row| {
            Ok(CachedTreeLocationRow {
                tree_key: row.get(0)?,
                virtual_path: row.get(1)?,
                snow_path: row.get(2)?,
            })
        })?;

        let mut locations = Vec::new();
        for row in rows {
            let row = row?;
            locations.push(CachedTreeLocation {
                tree_key: TreeKey::parse(&row.tree_key)?,
                virtual_path: row.virtual_path,
                snow_path: SnowPath::parse(&row.snow_path)?,
            });
        }
        Ok(locations)
    }

    fn lock(&self) -> SidecarResult<MutexGuard<'_, Connection>> {
        self.conn.lock().map_err(|_| SidecarError::LockPoisoned)
    }
}

struct PassiveCueRow {
    id: i64,
    snow_path: String,
    source_host: String,
    original_abs_path: String,
    mtime_min_ns: Option<i64>,
    mtime_max_ns: Option<i64>,
    uploaded_at: String,
    total_bytes: i64,
}

struct CommittedObjectRow {
    snow_path: String,
    name: String,
    total_bytes: i64,
    committed_at: String,
}

struct SemanticStateRow {
    snow_path: String,
    status: String,
    description: Option<String>,
    tags_json: Option<String>,
    confidence: Option<f64>,
    sample_cache_json: Option<String>,
    updated_at: String,
}

struct CachedTreeLocationRow {
    tree_key: String,
    virtual_path: String,
    snow_path: String,
}

fn initialize_schema(conn: &Connection) -> SidecarResult<()> {
    conn.execute_batch(SCHEMA_SQL)?;
    Ok(())
}

fn format_timestamp(timestamp: DateTime<Utc>) -> String {
    timestamp.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn parse_timestamp(value: &str) -> SidecarResult<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.with_timezone(&Utc))
        .map_err(|error| {
            SidecarError::InvalidData(format!("invalid RFC 3339 timestamp {value:?}: {error}"))
        })
}

fn u64_to_i64(value: u64) -> SidecarResult<i64> {
    i64::try_from(value).map_err(|_| {
        SidecarError::InvalidData(format!("value {value} exceeds SQLite INTEGER range"))
    })
}

fn i64_to_u64(value: i64) -> SidecarResult<u64> {
    u64::try_from(value)
        .map_err(|_| SidecarError::InvalidData(format!("negative total_bytes value {value}")))
}
