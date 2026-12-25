//! Thread-safe local SQLite sidecar database handle.

use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{params, Connection, InterruptHandle, OptionalExtension};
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

/// Connection-lease-bound cancellation token for sidecar SQLite work.
///
/// Cancelling a token interrupts SQLite only while a cancellable operation
/// currently holds the connection lease. Background work that is merely
/// waiting for the connection mutex therefore cannot disrupt a foreground
/// query that owns the connection.
pub struct SidecarCancellationToken {
    cancelled: AtomicBool,
    interrupt_state: std::sync::Mutex<Option<Arc<InterruptHandle>>>,
}

impl SidecarCancellationToken {
    /// Create a fresh, non-cancelled token.
    pub fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
            interrupt_state: std::sync::Mutex::new(None),
        }
    }

    /// Return whether this token has been cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    /// Cancel this token and interrupt the currently leased SQLite operation.
    ///
    /// The interrupt handle is present only while a cancellable operation owns
    /// the connection lease, so foreground queries are never disrupted.
    pub fn cancel(&self) {
        let state = self
            .interrupt_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.cancelled.store(true, Ordering::Release);
        if let Some(handle) = state.as_ref() {
            handle.interrupt();
        }
    }

    fn bind_interrupt(
        &self,
        handle: Arc<InterruptHandle>,
    ) -> SidecarResult<InterruptLeaseGuard<'_>> {
        let mut state = self
            .interrupt_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.is_cancelled() {
            return Err(SidecarError::Cancelled);
        }
        *state = Some(handle);
        Ok(InterruptLeaseGuard { token: self })
    }

    /// Synchronize the final transaction commit decision with `cancel()`.
    ///
    /// Holding `interrupt_state` across `tx.commit()` linearizes cancellation
    /// against commit so `cancel()` can never observe a cancelled token while
    /// a commit slips in afterward.
    fn lock_for_commit(&self) -> SidecarResult<MutexGuard<'_, Option<Arc<InterruptHandle>>>> {
        let state = self
            .interrupt_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.is_cancelled() {
            return Err(SidecarError::Cancelled);
        }
        Ok(state)
    }
}

impl Default for SidecarCancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

/// RAII guard that clears the connection interrupt lease when dropped.
struct InterruptLeaseGuard<'a> {
    token: &'a SidecarCancellationToken,
}

impl Drop for InterruptLeaseGuard<'_> {
    fn drop(&mut self) {
        let mut state = self
            .token
            .interrupt_state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *state = None;
    }
}

/// A cheaply cloneable, thread-safe handle to the local SQLite sidecar.
///
/// The underlying `rusqlite::Connection` is guarded by a process-local
/// `std::sync::Mutex`, allowing async API handlers and CLI code to share one
/// database handle safely.
#[derive(Clone)]
pub struct SidecarDb {
    conn: Arc<Mutex<Connection>>,
    interrupt: Arc<rusqlite::InterruptHandle>,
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
        Ok(Self::from_connection(conn))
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
        Ok(Self::from_connection(conn))
    }

    fn from_connection(conn: Connection) -> Self {
        let interrupt = Arc::new(conn.get_interrupt_handle());
        Self {
            conn: Arc::new(Mutex::new(conn)),
            interrupt,
        }
    }

    /// Interrupt any SQLite statement currently running on this connection.
    ///
    /// The interrupt handle is stored separately from the connection mutex, so
    /// this call never blocks on a stalled or in-flight SQLite operation.
    pub fn interrupt(&self) {
        self.interrupt.interrupt();
    }

    /// Return a cloneable handle that can interrupt in-flight SQLite work.
    pub fn interrupt_handle(&self) -> Arc<rusqlite::InterruptHandle> {
        Arc::clone(&self.interrupt)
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
        record_committed_object_on(&conn, record)
    }

    /// Cancellable variant of [`SidecarDb::record_committed_object`] used by
    /// background best-effort tasks.
    pub fn record_committed_object_cancellable(
        &self,
        record: &CommittedObjectRecord,
        token: &SidecarCancellationToken,
    ) -> SidecarResult<()> {
        self.run_cancellable(token, |conn, token| {
            let tx = conn.transaction()?;
            record_committed_object_on(&tx, record)?;
            commit_cancellable(tx, Some(token))
        })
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
        cache_fs_tree_on(&mut conn, tree_key, tree, None)
    }

    /// Cancellable variant of [`SidecarDb::cache_fs_tree`] used by background
    /// best-effort tasks.
    pub fn cache_fs_tree_cancellable(
        &self,
        tree_key: &TreeKey,
        tree: &FsTree,
        token: &SidecarCancellationToken,
    ) -> SidecarResult<usize> {
        self.run_cancellable(token, |conn, token| {
            if token.is_cancelled() {
                return Err(SidecarError::Cancelled);
            }
            cache_fs_tree_on(conn, tree_key, tree, Some(token))
        })
    }

    /// Return whether `tree_key` has already been cached locally.
    ///
    /// Consults both the `cached_trees` marker table (so empty trees are
    /// reported as cached) and `fs_tree_cache` for compatibility with existing
    /// databases.
    pub fn has_cached_tree(&self, tree_key: &TreeKey) -> SidecarResult<bool> {
        let conn = self.lock()?;
        has_cached_tree_on(&conn, tree_key)
    }

    /// Cancellable variant of [`SidecarDb::has_cached_tree`] used by
    /// background best-effort tasks.
    pub fn has_cached_tree_cancellable(
        &self,
        tree_key: &TreeKey,
        token: &SidecarCancellationToken,
    ) -> SidecarResult<bool> {
        self.run_cancellable(token, |conn, token| {
            if token.is_cancelled() {
                return Err(SidecarError::Cancelled);
            }
            has_cached_tree_on(conn, tree_key)
        })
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

    /// Reverse-lookup cached tree locations that reference `snow_path`,
    /// restricted strictly to `allowed_tree_keys`.
    ///
    /// Returns immediately without touching SQLite when `allowed_tree_keys` is
    /// empty. Results are ordered deterministically by `tree_key` then
    /// `virtual_path`.
    pub fn lookup_trees_for_object_in(
        &self,
        snow_path: &SnowPath,
        allowed_tree_keys: &BTreeSet<TreeKey>,
    ) -> SidecarResult<Vec<CachedTreeLocation>> {
        if allowed_tree_keys.is_empty() {
            return Ok(Vec::new());
        }
        let allowed: BTreeSet<&str> = allowed_tree_keys.iter().map(|key| key.as_str()).collect();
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
            if !allowed.contains(row.tree_key.as_str()) {
                continue;
            }
            locations.push(CachedTreeLocation {
                tree_key: TreeKey::parse(&row.tree_key)?,
                virtual_path: row.virtual_path,
                snow_path: SnowPath::parse(&row.snow_path)?,
            });
        }
        Ok(locations)
    }

    /// Delete every cached tree key that is not present in `keep_tree_keys`
    /// from both `fs_tree_cache` and `cached_trees` in one transaction.
    ///
    /// Returns the number of distinct previously cached tree keys that were
    /// pruned. An empty `keep_tree_keys` set prunes the entire tree cache.
    pub fn prune_tree_cache_except(
        &self,
        keep_tree_keys: &BTreeSet<TreeKey>,
    ) -> SidecarResult<usize> {
        let mut conn = self.lock()?;
        prune_tree_cache_except_on(&mut conn, keep_tree_keys, None)
    }

    /// Cancellable variant of [`SidecarDb::prune_tree_cache_except`] used by
    /// background best-effort tasks.
    pub fn prune_tree_cache_except_cancellable(
        &self,
        keep_tree_keys: &BTreeSet<TreeKey>,
        token: &SidecarCancellationToken,
    ) -> SidecarResult<usize> {
        self.run_cancellable(token, |conn, token| {
            if token.is_cancelled() {
                return Err(SidecarError::Cancelled);
            }
            prune_tree_cache_except_on(conn, keep_tree_keys, Some(token))
        })
    }

    /// Remove specific cached tree keys from both `fs_tree_cache` and
    /// `cached_trees` in one transaction.
    ///
    /// Returns the number of distinct requested keys that actually existed in
    /// either table.
    pub fn remove_cached_trees(&self, tree_keys: &[TreeKey]) -> SidecarResult<usize> {
        let mut conn = self.lock()?;
        remove_cached_trees_on(&mut conn, tree_keys, None)
    }

    /// Cancellable variant of [`SidecarDb::remove_cached_trees`] used by
    /// background best-effort tasks.
    pub fn remove_cached_trees_cancellable(
        &self,
        tree_keys: &[TreeKey],
        token: &SidecarCancellationToken,
    ) -> SidecarResult<usize> {
        self.run_cancellable(token, |conn, token| {
            if token.is_cancelled() {
                return Err(SidecarError::Cancelled);
            }
            remove_cached_trees_on(conn, tree_keys, Some(token))
        })
    }

    fn run_cancellable<T, F>(&self, token: &SidecarCancellationToken, f: F) -> SidecarResult<T>
    where
        F: FnOnce(&mut Connection, &SidecarCancellationToken) -> SidecarResult<T>,
    {
        if token.is_cancelled() {
            return Err(SidecarError::Cancelled);
        }
        let mut conn = self.lock()?;
        let _lease = token.bind_interrupt(Arc::clone(&self.interrupt))?;
        match f(&mut conn, token) {
            Err(SidecarError::Sqlite(err))
                if token.is_cancelled() && sqlite_error_is_interrupt(&err) =>
            {
                Err(SidecarError::Cancelled)
            }
            other => other,
        }
    }

    fn lock(&self) -> SidecarResult<MutexGuard<'_, Connection>> {
        self.conn.lock().map_err(|_| SidecarError::LockPoisoned)
    }
}

fn record_committed_object_on(
    conn: &Connection,
    record: &CommittedObjectRecord,
) -> SidecarResult<()> {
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

fn cache_fs_tree_on(
    conn: &mut Connection,
    tree_key: &TreeKey,
    tree: &FsTree,
    token: Option<&SidecarCancellationToken>,
) -> SidecarResult<usize> {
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
    commit_cancellable(tx, token)?;
    Ok(cached)
}

fn has_cached_tree_on(conn: &Connection, tree_key: &TreeKey) -> SidecarResult<bool> {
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

fn prune_tree_cache_except_on(
    conn: &mut Connection,
    keep_tree_keys: &BTreeSet<TreeKey>,
    token: Option<&SidecarCancellationToken>,
) -> SidecarResult<usize> {
    let tx = conn.transaction()?;
    let existing = {
        let mut stmt = tx.prepare(
            "SELECT tree_key FROM cached_trees
             UNION
             SELECT DISTINCT tree_key FROM fs_tree_cache
             ORDER BY tree_key ASC",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        let mut keys = Vec::new();
        for row in rows {
            keys.push(row?);
        }
        keys
    };

    if keep_tree_keys.is_empty() {
        let pruned = existing.len();
        tx.execute("DELETE FROM fs_tree_cache", [])?;
        tx.execute("DELETE FROM cached_trees", [])?;
        commit_cancellable(tx, token)?;
        return Ok(pruned);
    }

    let keep: BTreeSet<&str> = keep_tree_keys.iter().map(|key| key.as_str()).collect();
    let to_prune: Vec<String> = existing
        .into_iter()
        .filter(|tree_key| !keep.contains(tree_key.as_str()))
        .collect();
    for tree_key in &to_prune {
        tx.execute(
            "DELETE FROM fs_tree_cache WHERE tree_key = ?1",
            params![tree_key],
        )?;
        tx.execute(
            "DELETE FROM cached_trees WHERE tree_key = ?1",
            params![tree_key],
        )?;
    }
    commit_cancellable(tx, token)?;
    Ok(to_prune.len())
}

fn remove_cached_trees_on(
    conn: &mut Connection,
    tree_keys: &[TreeKey],
    token: Option<&SidecarCancellationToken>,
) -> SidecarResult<usize> {
    let tx = conn.transaction()?;
    let unique: BTreeSet<&str> = tree_keys.iter().map(|key| key.as_str()).collect();
    let mut removed = 0usize;
    for tree_key in unique {
        let exists: i64 = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM cached_trees WHERE tree_key = ?1)
                OR EXISTS(SELECT 1 FROM fs_tree_cache WHERE tree_key = ?1)",
            params![tree_key],
            |row| row.get(0),
        )?;
        if exists != 0 {
            removed += 1;
        }
        tx.execute(
            "DELETE FROM fs_tree_cache WHERE tree_key = ?1",
            params![tree_key],
        )?;
        tx.execute(
            "DELETE FROM cached_trees WHERE tree_key = ?1",
            params![tree_key],
        )?;
    }
    commit_cancellable(tx, token)?;
    Ok(removed)
}

fn commit_cancellable(
    tx: rusqlite::Transaction<'_>,
    token: Option<&SidecarCancellationToken>,
) -> SidecarResult<()> {
    if let Some(token) = token {
        let _commit_guard = token.lock_for_commit()?;
        tx.commit()?;
        return Ok(());
    }
    tx.commit()?;
    Ok(())
}

fn sqlite_error_is_interrupt(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(sqlite_error, _)
            if sqlite_error.code == rusqlite::ErrorCode::OperationInterrupted
    )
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

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::time::{Duration, Instant};

    use snowstor_core::Sha256Hex;

    use super::*;

    fn spawn_long_query(
        db: &SidecarDb,
    ) -> (Arc<Barrier>, std::thread::JoinHandle<rusqlite::Result<i64>>) {
        let worker_db = db.clone();
        let started = Arc::new(Barrier::new(2));
        let worker_started = Arc::clone(&started);
        let worker = std::thread::spawn(move || {
            let conn = worker_db.lock().expect("lock sidecar connection");
            worker_started.wait();
            conn.query_row(
                "WITH RECURSIVE cnt(x) AS (
                    SELECT 1
                    UNION ALL
                    SELECT x + 1 FROM cnt WHERE x < 1000000000
                 )
                 SELECT count(*) FROM cnt",
                [],
                |row| row.get::<_, i64>(0),
            )
        });
        (started, worker)
    }

    fn assert_interrupted(result: rusqlite::Result<i64>) {
        match result {
            Err(rusqlite::Error::SqliteFailure(err, _)) => {
                assert_eq!(err.code, rusqlite::ErrorCode::OperationInterrupted);
            }
            other => panic!("expected interrupted SQLite query, got {other:?}"),
        }
    }

    #[test]
    fn interrupt_cancels_in_flight_query_without_blocking_on_connection_lock() {
        let db = SidecarDb::open_in_memory().expect("open in-memory sidecar");
        let (started, worker) = spawn_long_query(&db);
        started.wait();
        std::thread::sleep(Duration::from_millis(25));

        let interrupt_started = Instant::now();
        db.interrupt();
        assert!(
            interrupt_started.elapsed() < Duration::from_millis(100),
            "interrupt() must never wait for the connection mutex"
        );

        let result = worker.join().expect("join query worker");
        assert_interrupted(result);
    }

    #[test]
    fn interrupt_handle_cancels_in_flight_query() {
        let db = SidecarDb::open_in_memory().expect("open in-memory sidecar");
        let handle = db.interrupt_handle();
        let (started, worker) = spawn_long_query(&db);
        started.wait();
        std::thread::sleep(Duration::from_millis(25));

        handle.interrupt();

        let result = worker.join().expect("join query worker");
        assert_interrupted(result);
    }

    fn committed_record(name: &str) -> CommittedObjectRecord {
        CommittedObjectRecord {
            snow_path: SnowPath::new(Sha256Hex::from_bytes(name.as_bytes()), name).unwrap(),
            name: name.to_string(),
            total_bytes: 4,
            committed_at: Utc::now(),
        }
    }

    #[test]
    fn cancelled_worker_waiting_on_connection_lock_does_not_disrupt_foreground_query() {
        let db = SidecarDb::open_in_memory().expect("open in-memory sidecar");
        let fg_started = Arc::new(Barrier::new(2));
        let fg_db = db.clone();
        let fg_barrier = Arc::clone(&fg_started);
        let fg_thread = std::thread::spawn(move || {
            let fg_conn = fg_db.lock().expect("hold foreground connection");
            fg_barrier.wait();
            // Execute a real multi-step SQLite recursive query while a
            // concurrent background worker waits on the lock and is cancelled.
            fg_conn.query_row(
                "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 2000000) SELECT COUNT(*) FROM cnt",
                [],
                |row| row.get::<_, i64>(0),
            )
        });

        fg_started.wait();
        let token = Arc::new(SidecarCancellationToken::new());
        let worker_db = db.clone();
        let worker_token = Arc::clone(&token);
        let record = committed_record("background.bin");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = worker_db.record_committed_object_cancellable(&record, &worker_token);
            done_tx.send(result).expect("send worker result");
        });

        // Give the background worker time to block on the connection mutex held
        // by the active foreground query.
        std::thread::sleep(Duration::from_millis(15));
        assert!(
            done_rx.try_recv().is_err(),
            "background worker must still be waiting on the connection lock"
        );

        let cancel_started = Instant::now();
        token.cancel();
        assert!(
            cancel_started.elapsed() < Duration::from_millis(100),
            "cancel() must not wait for the connection mutex"
        );

        let fg_count = fg_thread
            .join()
            .expect("join foreground thread")
            .expect("active foreground SQLite query must not be interrupted by background cancel");
        assert_eq!(fg_count, 2_000_000);

        let result = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("receive worker result");
        assert!(
            matches!(result, Err(SidecarError::Cancelled)),
            "expected cancelled worker, got {result:?}"
        );
        worker.join().expect("join worker");

        assert!(db.list_committed_objects().unwrap().is_empty());
        assert!(token.interrupt_state.lock().unwrap().is_none());
    }

    #[test]
    fn token_cancel_interrupts_in_flight_cancellable_query_cleanly() {
        let db = SidecarDb::open_in_memory().expect("open in-memory sidecar");
        let token = Arc::new(SidecarCancellationToken::new());
        let started = Arc::new(Barrier::new(2));
        let worker_db = db.clone();
        let worker_token = Arc::clone(&token);
        let worker_started = Arc::clone(&started);
        let worker = std::thread::spawn(move || {
            let result: SidecarResult<i64> =
                worker_db.run_cancellable(&worker_token, |conn, _token| {
                    worker_started.wait();
                    let count: i64 = conn.query_row(
                        "WITH RECURSIVE cnt(x) AS (
                            SELECT 1
                            UNION ALL
                            SELECT x + 1 FROM cnt WHERE x < 1000000000
                         )
                         SELECT count(*) FROM cnt",
                        [],
                        |row| row.get(0),
                    )?;
                    Ok(count)
                });
            result
        });

        started.wait();
        std::thread::sleep(Duration::from_millis(25));
        token.cancel();

        let result = worker.join().expect("join cancellable worker");
        assert!(
            matches!(result, Err(SidecarError::Cancelled)),
            "expected cancelled query, got {result:?}"
        );
        assert!(token.interrupt_state.lock().unwrap().is_none());

        // Subsequent foreground queries on the same SidecarDb still succeed.
        let record = committed_record("after-cancel.bin");
        db.record_committed_object(&record).unwrap();
        let listed = db.list_committed_objects().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0], record);
        assert_eq!(db.pragma_status().unwrap().synchronous, 2);
    }
}
