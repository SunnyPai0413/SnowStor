//! Single authoritative local SQLite database handle for SnowStor.
//!
//! All metadata, versions, relations, trees, ingestion clues, mirror state,
//! AI semantics (with FTS5), and embeddings live in one NVMe SQLite database.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use snowstor_core::{
    generate_ulid, new_entity_id, validate_tree_name, validate_virtual_path, BlobHash, EntityKind,
    EntityMeta,
};
use tracing::warn;

use crate::embeddings::{
    cosine_similarity, decode_embedding_f32_le, encode_embedding_f32_le, normalize_embedding_f32,
    VEC0_DIMENSION,
};
use crate::error::{DbError, DbResult};
use crate::model::*;
use crate::schema::{LATEST_SCHEMA_VERSION, SCHEMA_SQL};
use crate::time::{format_utc, normalize_utc_text, parse_utc};

/// Default orphan entity grace period in seconds (7 days).
pub const DEFAULT_ORPHAN_GRACE_SECS: i64 = 7 * 24 * 60 * 60;

/// Default orphan entity grace period (7 days).
pub fn default_orphan_grace() -> Duration {
    Duration::seconds(DEFAULT_ORPHAN_GRACE_SECS)
}

/// A cheaply cloneable, thread-safe handle to the authoritative SQLite DB.
///
/// The underlying `rusqlite::Connection` is guarded by a process-local
/// `std::sync::Mutex`, allowing CLI code to share one database handle safely.
#[derive(Clone)]
pub struct MetaDb {
    conn: Arc<Mutex<Connection>>,
    vec_state: Arc<VecState>,
    extension_warning: Option<String>,
    /// Unit tests and `test-util` builds cannot rely on loading the optional
    /// `sqlite-vec` extension, so they may exercise the vec0 setup/search
    /// paths with ordinary stand-in tables. Production handles always validate
    /// strictly and never use the stand-in.
    #[cfg(any(test, feature = "test-util"))]
    allow_vec0_standin: bool,
}

/// Mutable vector-backend state shared by all clones of a `MetaDb` handle.
///
/// `retry_setup` is set only when a validated/loaded `sqlite-vec` extension
/// could not finish its idempotent startup reconciliation because another
/// writer held the SQLite write lock past `busy_timeout`, or a similar
/// transient lock error. The next vector operation retries non-blockingly
/// instead of staying on the cosine fallback for the rest of the process
/// lifetime.
struct VecState {
    backend: AtomicU8,
    retry_setup: AtomicBool,
    recovered: AtomicBool,
}

const VEC_BACKEND_COSINE: u8 = 0;
const VEC_BACKEND_SQLITE_VEC: u8 = 1;

impl VecState {
    fn new(backend: VecBackend, retry_setup: bool) -> Self {
        let state = Self {
            backend: AtomicU8::new(VEC_BACKEND_COSINE),
            retry_setup: AtomicBool::new(retry_setup),
            recovered: AtomicBool::new(false),
        };
        state.set_backend(backend);
        state
    }

    fn backend(&self) -> VecBackend {
        match self.backend.load(Ordering::Acquire) {
            VEC_BACKEND_SQLITE_VEC => VecBackend::SqliteVec,
            _ => VecBackend::ExactCosine,
        }
    }

    fn set_backend(&self, backend: VecBackend) {
        let encoded = match backend {
            VecBackend::SqliteVec => VEC_BACKEND_SQLITE_VEC,
            VecBackend::ExactCosine => VEC_BACKEND_COSINE,
        };
        self.backend.store(encoded, Ordering::Release);
    }
}

impl std::fmt::Debug for MetaDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetaDb")
            .field("vec_backend", &self.current_vec_backend())
            .finish_non_exhaustive()
    }
}

/// Validate a configured `sqlite-vec` extension path before loading it.
///
/// Rules (all local, no network):
/// * path must exist and be a regular file (symlinks and directories rejected);
/// * file must not be group- or world-writable (`mode & 0o022 == 0`);
/// * the canonicalized parent directory must not be group- or world-writable.
pub fn validate_sqlite_vec_extension_path(path: &Path) -> DbResult<()> {
    if path.as_os_str().is_empty() {
        return Err(DbError::UnsafeExtension(
            "extension path is empty".to_string(),
        ));
    }
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        DbError::UnsafeExtension(format!("cannot stat extension {}: {error}", path.display()))
    })?;
    if !metadata.file_type().is_file() {
        return Err(DbError::UnsafeExtension(format!(
            "extension {} is not a regular file",
            path.display()
        )));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let file_mode = metadata.permissions().mode();
        if file_mode & 0o022 != 0 {
            return Err(DbError::UnsafeExtension(format!(
                "extension {} is group/world writable (mode {file_mode:o})",
                path.display()
            )));
        }

        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let canonical_parent = fs::canonicalize(parent).map_err(|error| {
            DbError::UnsafeExtension(format!(
                "cannot resolve extension parent directory {}: {error}",
                parent.display()
            ))
        })?;
        let parent_metadata = fs::metadata(&canonical_parent).map_err(|error| {
            DbError::UnsafeExtension(format!(
                "cannot stat extension parent directory {}: {error}",
                canonical_parent.display()
            ))
        })?;
        if !parent_metadata.is_dir() {
            return Err(DbError::UnsafeExtension(format!(
                "extension parent {} is not a directory",
                canonical_parent.display()
            )));
        }
        let parent_mode = parent_metadata.permissions().mode();
        if parent_mode & 0o022 != 0 {
            return Err(DbError::UnsafeExtension(format!(
                "extension parent directory {} is group/world writable (mode {parent_mode:o})",
                canonical_parent.display()
            )));
        }
    }

    Ok(())
}

impl MetaDb {
    /// Open (or create) the database at `path`, configure connection pragmas,
    /// apply pending schema migrations, and use the exact cosine vector
    /// fallback.
    pub fn open(path: impl AsRef<Path>) -> DbResult<Self> {
        Self::open_with_vec_extension(path, None)
    }

    /// Open (or create) the database and optionally load a validated local
    /// `sqlite-vec` extension.
    ///
    /// Extension validation or load failure is logged as a warning and falls
    /// back to exact cosine similarity; it never blocks opening.
    pub fn open_with_vec_extension(
        path: impl AsRef<Path>,
        sqlite_vec_path: Option<&Path>,
    ) -> DbResult<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(path)?;
        configure_connection(&conn)?;
        Self::from_configured_connection(conn, sqlite_vec_path, true)
    }

    /// Open (or create) the database without applying schema migrations.
    ///
    /// Primarily useful for exercising `schema_version() == 0` before calling
    /// [`MetaDb::migrate`]. No vector extension is loaded in this mode.
    pub fn open_unmigrated(path: impl AsRef<Path>) -> DbResult<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let conn = Connection::open(path)?;
        configure_connection(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            vec_state: Arc::new(VecState::new(VecBackend::ExactCosine, false)),
            extension_warning: None,
            #[cfg(any(test, feature = "test-util"))]
            allow_vec0_standin: false,
        })
    }

    /// Open a migrated in-memory database (primarily for tests and
    /// short-lived read-only tooling).
    pub fn open_in_memory() -> DbResult<Self> {
        Self::open_in_memory_with_vec_extension(None)
    }

    /// Open a migrated in-memory database with an optional validated
    /// `sqlite-vec` extension path.
    pub fn open_in_memory_with_vec_extension(sqlite_vec_path: Option<&Path>) -> DbResult<Self> {
        let conn = Connection::open_in_memory()?;
        configure_connection(&conn)?;
        Self::from_configured_connection(conn, sqlite_vec_path, true)
    }

    /// Open an unmigrated in-memory database.
    pub fn open_in_memory_unmigrated() -> DbResult<Self> {
        let conn = Connection::open_in_memory()?;
        configure_connection(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            vec_state: Arc::new(VecState::new(VecBackend::ExactCosine, false)),
            extension_warning: None,
            #[cfg(any(test, feature = "test-util"))]
            allow_vec0_standin: false,
        })
    }

    fn from_configured_connection(
        conn: Connection,
        sqlite_vec_path: Option<&Path>,
        migrate: bool,
    ) -> DbResult<Self> {
        if migrate {
            migrate_connection(&conn, Utc::now())?;
        }
        let outcome = if migrate {
            configure_vec_extension(&conn, sqlite_vec_path)
        } else {
            VecSetupOutcome {
                backend: VecBackend::ExactCosine,
                warning: None,
                retryable: false,
            }
        };
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            vec_state: Arc::new(VecState::new(outcome.backend, outcome.retryable)),
            extension_warning: outcome.warning,
            #[cfg(any(test, feature = "test-util"))]
            allow_vec0_standin: false,
        })
    }

    fn lock(&self) -> DbResult<MutexGuard<'_, Connection>> {
        self.conn.lock().map_err(|_| DbError::LockPoisoned)
    }

    fn current_vec_backend(&self) -> VecBackend {
        self.vec_state.backend()
    }

    /// Retry a transiently deferred `sqlite-vec` setup without blocking on a
    /// concurrent writer. Safe to call with the connection mutex already held.
    fn refresh_vec_backend(&self, conn: &Connection) {
        if !self.vec_state.retry_setup.load(Ordering::Acquire) {
            return;
        }
        if self.current_vec_backend() == VecBackend::SqliteVec {
            self.vec_state.retry_setup.store(false, Ordering::Release);
            return;
        }
        match self.setup_vec0_for_refresh(conn) {
            Ok(()) => {
                self.vec_state.set_backend(VecBackend::SqliteVec);
                self.vec_state.retry_setup.store(false, Ordering::Release);
                self.vec_state.recovered.store(true, Ordering::Release);
            }
            Err(error) if is_sqlite_busy_or_locked(&error) => {
                // Another writer is still active: keep the cosine fallback for
                // this operation and retry on the next vector/status call.
            }
            Err(error) => {
                self.vec_state.retry_setup.store(false, Ordering::Release);
                warn!("sqlite-vec lazy setup retry failed, staying on exact cosine: {error}");
            }
        }
    }

    fn setup_vec0_for_refresh(&self, conn: &Connection) -> DbResult<()> {
        #[cfg(any(test, feature = "test-util"))]
        {
            if self.allow_vec0_standin {
                return try_setup_vec0_nonblocking_with(conn, setup_vec0_standin);
            }
        }
        try_setup_vec0_nonblocking(conn)
    }

    /// Return the active vector backend for this handle.
    ///
    /// If startup reconciliation was deferred because a concurrent writer held
    /// the SQLite write lock beyond `busy_timeout`, this performs a
    /// non-blocking retry so the handle can recover to `sqlite-vec` instead of
    /// degrading permanently.
    pub fn vec_backend(&self) -> VecBackend {
        if self.vec_state.retry_setup.load(Ordering::Acquire) {
            if let Ok(conn) = self.conn.try_lock() {
                self.refresh_vec_backend(&conn);
            }
        }
        self.current_vec_backend()
    }

    /// Return the warning recorded when `sqlite-vec` validation/loading fell
    /// back to exact cosine, if any.
    pub fn extension_warning(&self) -> Option<&str> {
        if self.vec_state.recovered.load(Ordering::Acquire) {
            None
        } else {
            self.extension_warning.as_deref()
        }
    }

    /// Return the actual `journal_mode`, `synchronous`, `foreign_keys`, and
    /// `busy_timeout` pragma values on the live connection.
    pub fn pragma_status(&self) -> DbResult<SqlitePragmaStatus> {
        let conn = self.lock()?;
        let journal_mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
        let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
        let foreign_keys: i64 = conn.query_row("PRAGMA foreign_keys", [], |row| row.get(0))?;
        let busy_timeout: i64 = conn.query_row("PRAGMA busy_timeout", [], |row| row.get(0))?;
        Ok(SqlitePragmaStatus {
            journal_mode,
            synchronous,
            foreign_keys: foreign_keys != 0,
            busy_timeout,
        })
    }

    /// Enable the test-only ordinary-table `vec0` stand-in and mark the
    /// `sqlite-vec` backend active for this handle.
    ///
    /// Only compiled for unit tests and `test-util` builds. Callers are
    /// responsible for creating a compatible ordinary
    /// `ai_semantics_vec(entity_id, embedding)` table; production builds never
    /// expose or use this stand-in.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn enable_vec0_standin(&mut self) {
        self.allow_vec0_standin = true;
        self.vec_state.set_backend(VecBackend::SqliteVec);
        self.vec_state.retry_setup.store(false, Ordering::Release);
    }

    /// Low-level escape hatch that runs a closure with the raw connection.
    ///
    /// This intentionally bypasses database validation and is only compiled
    /// for unit tests and `test-util` builds; production builds never expose
    /// the raw `rusqlite::Connection`.
    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn with_raw_connection<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> DbResult<T> {
        let conn = self.lock()?;
        Ok(f(&conn)?)
    }

    // ------------------------------------------------------------------
    // Schema migrations
    // ------------------------------------------------------------------

    /// Apply all pending schema migrations idempotently and return the current
    /// schema version.
    pub fn migrate(&self) -> DbResult<u32> {
        let conn = self.lock()?;
        migrate_connection(&conn, Utc::now())
    }

    /// Return the highest applied schema migration version, or `0` when the
    /// database has not been migrated.
    pub fn schema_version(&self) -> DbResult<u32> {
        let conn = self.lock()?;
        schema_version_conn(&conn)
    }

    /// List applied schema migrations ordered by version.
    pub fn list_migrations(&self) -> DbResult<Vec<SchemaMigrationRecord>> {
        let conn = self.lock()?;
        if !table_exists(&conn, "schema_migrations")? {
            return Ok(Vec::new());
        }
        let mut statement =
            conn.prepare("SELECT version, applied_at FROM schema_migrations ORDER BY version")?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut migrations = Vec::new();
        for row in rows {
            let (version, applied_at) = row?;
            let version = u32::try_from(version)
                .map_err(|_| DbError::InvalidData(format!("invalid migration {version}")))?;
            migrations.push(SchemaMigrationRecord {
                version,
                applied_at: parse_utc(&applied_at, "schema_migrations.applied_at")?,
            });
        }
        Ok(migrations)
    }

    // ------------------------------------------------------------------
    // Blobs
    // ------------------------------------------------------------------

    /// Record (or re-verify) a blob row at the current time.
    pub fn record_blob(&self, hash: &BlobHash, size: u64) -> DbResult<BlobRecord> {
        self.record_blob_at(hash, size, Utc::now())
    }

    /// Record (or re-verify) a blob row with an explicit timestamp.
    pub fn record_blob_at(
        &self,
        hash: &BlobHash,
        size: u64,
        at: DateTime<Utc>,
    ) -> DbResult<BlobRecord> {
        let conn = self.lock()?;
        let (record, _) = ensure_blob_conn(&conn, hash, size, at)?;
        Ok(record)
    }

    /// Fetch one blob row.
    pub fn get_blob(&self, hash: &BlobHash) -> DbResult<Option<BlobRecord>> {
        let conn = self.lock()?;
        get_blob_conn(&conn, hash)
    }

    /// List all blob rows ordered by hash.
    pub fn list_blobs(&self) -> DbResult<Vec<BlobRecord>> {
        let conn = self.lock()?;
        list_blobs_conn(&conn)
    }

    /// Return the active blob hash set:
    /// `entities.blob_hash UNION entity_versions.blob_hash` ignoring NULLs.
    pub fn active_blob_hashes(&self) -> DbResult<BTreeSet<BlobHash>> {
        let conn = self.lock()?;
        active_blob_hashes_conn(&conn)
    }

    /// List blob rows that are not part of the active blob set.
    pub fn list_inactive_blobs(&self) -> DbResult<Vec<BlobRecord>> {
        let conn = self.lock()?;
        let active = active_blob_hashes_conn(&conn)?;
        let blobs = list_blobs_conn(&conn)?;
        Ok(blobs
            .into_iter()
            .filter(|blob| !active.contains(&blob.hash))
            .collect())
    }

    /// Delete one inactive blob row and all `mirror_state` rows referencing it.
    ///
    /// Returns `false` when no blob row existed. Deleting a blob that is still
    /// active (referenced by an entity or entity version) is rejected.
    pub fn delete_blob(&self, hash: &BlobHash) -> DbResult<bool> {
        let deleted = self.delete_blobs(std::slice::from_ref(hash))?;
        Ok(deleted > 0)
    }

    /// Delete multiple inactive blob rows atomically, synchronously cleaning
    /// `mirror_state` rows that reference them.
    pub fn delete_blobs(&self, hashes: &[BlobHash]) -> DbResult<usize> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let active = active_blob_hashes_conn(&tx)?;
        for hash in hashes {
            if active.contains(hash) {
                return Err(DbError::InvalidData(format!(
                    "cannot delete active blob {hash}"
                )));
            }
        }
        let mut deleted = 0usize;
        for hash in hashes {
            tx.execute(
                "DELETE FROM mirror_state WHERE blob_hash = ?1",
                params![hash.as_str()],
            )?;
            deleted += tx.execute("DELETE FROM blobs WHERE hash = ?1", params![hash.as_str()])?;
        }
        tx.commit()?;
        Ok(deleted)
    }

    // ------------------------------------------------------------------
    // Entities
    // ------------------------------------------------------------------

    /// Create a new entity at the current time.
    pub fn create_entity(&self, input: NewEntityInput) -> DbResult<EntityRecord> {
        self.create_entity_at(input, Utc::now())
    }

    /// Create a new entity with an explicit timestamp.
    ///
    /// `meta_json` is validated via `EntityMeta::from_json_validated(kind)`;
    /// forbidden fields and invalid symlink rules are rejected. File entities
    /// with a blob hash receive an initial version 1.
    pub fn create_entity_at(
        &self,
        input: NewEntityInput,
        at: DateTime<Utc>,
    ) -> DbResult<EntityRecord> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let record = create_entity_conn(&tx, &input, at)?;
        tx.commit()?;
        Ok(record)
    }

    /// Fetch one entity by id.
    pub fn get_entity(&self, id: &str) -> DbResult<Option<EntityRecord>> {
        let conn = self.lock()?;
        get_entity_conn(&conn, id)
    }

    /// List all entities ordered by id.
    pub fn list_entities(&self) -> DbResult<Vec<EntityRecord>> {
        let conn = self.lock()?;
        list_entities_conn(&conn)
    }

    /// Update an entity's validated `meta_json` at the current time.
    pub fn update_entity_meta(&self, entity_id: &str, meta_json: &str) -> DbResult<EntityRecord> {
        self.update_entity_meta_at(entity_id, meta_json, Utc::now())
    }

    /// Update an entity's validated `meta_json` with an explicit timestamp.
    pub fn update_entity_meta_at(
        &self,
        entity_id: &str,
        meta_json: &str,
        at: DateTime<Utc>,
    ) -> DbResult<EntityRecord> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let existing = get_entity_conn(&tx, entity_id)?
            .ok_or_else(|| DbError::NotFound(format!("entity {entity_id}")))?;
        let (_, canonical) = validate_meta_json(meta_json, existing.kind)?;
        tx.execute(
            "UPDATE entities SET meta_json = ?1, updated_at = ?2 WHERE id = ?3",
            params![canonical, format_utc(at), entity_id],
        )?;
        let updated = get_entity_conn(&tx, entity_id)?
            .ok_or_else(|| DbError::NotFound(format!("entity {entity_id}")))?;
        tx.commit()?;
        Ok(updated)
    }

    /// Replace a file entity's blob, append a new monotonic version, and
    /// update the entity, tree entry timestamps, and blob row in one
    /// transaction.
    pub fn replace_entity_blob(
        &self,
        entity_id: &str,
        blob_hash: &BlobHash,
        size: u64,
        meta_json: &str,
    ) -> DbResult<EntityVersionRecord> {
        self.replace_entity_blob_at(entity_id, blob_hash, size, meta_json, Utc::now())
    }

    /// Same as [`MetaDb::replace_entity_blob`] with an explicit timestamp.
    pub fn replace_entity_blob_at(
        &self,
        entity_id: &str,
        blob_hash: &BlobHash,
        size: u64,
        meta_json: &str,
        at: DateTime<Utc>,
    ) -> DbResult<EntityVersionRecord> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let existing = get_entity_conn(&tx, entity_id)?
            .ok_or_else(|| DbError::NotFound(format!("entity {entity_id}")))?;
        if existing.kind != EntityKind::File {
            return Err(DbError::InvalidData(format!(
                "entity {entity_id} is not a file entity"
            )));
        }
        let (_, canonical) = validate_meta_json(meta_json, EntityKind::File)?;
        ensure_blob_conn(&tx, blob_hash, size, at)?;
        let next_version: i64 = tx.query_row(
            "SELECT COALESCE(MAX(version), 0) + 1 FROM entity_versions WHERE entity_id = ?1",
            params![entity_id],
            |row| row.get(0),
        )?;
        let created_at = format_utc(at);
        tx.execute(
            "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![entity_id, next_version, blob_hash.as_str(), created_at],
        )?;
        tx.execute(
            "UPDATE entities SET blob_hash = ?1, meta_json = ?2, updated_at = ?3 WHERE id = ?4",
            params![blob_hash.as_str(), canonical, created_at, entity_id],
        )?;
        tx.execute(
            "UPDATE tree_entries SET updated_at = ?1 WHERE entity_id = ?2",
            params![created_at, entity_id],
        )?;
        tx.commit()?;
        Ok(EntityVersionRecord {
            entity_id: entity_id.to_string(),
            version: next_version,
            blob_hash: blob_hash.clone(),
            created_at: at,
        })
    }

    /// List all historical versions of an entity ordered by version.
    pub fn list_entity_versions(&self, entity_id: &str) -> DbResult<Vec<EntityVersionRecord>> {
        let conn = self.lock()?;
        list_entity_versions_conn(&conn, entity_id)
    }

    // ------------------------------------------------------------------
    // Entity relations (cycle-checked with WITH RECURSIVE)
    // ------------------------------------------------------------------

    /// Add or update a parent -> child relation after a same-transaction
    /// `WITH RECURSIVE` cycle check.
    ///
    /// Duplicate `(parent_id, child_id)` edges update `rel_name` via
    /// `ON CONFLICT`; the cycle check still runs before every write.
    pub fn add_entity_relation(
        &self,
        parent_id: &str,
        child_id: &str,
        rel_name: &str,
    ) -> DbResult<EntityRelationRecord> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        if !entity_exists_conn(&tx, parent_id)? {
            return Err(DbError::NotFound(format!("entity {parent_id}")));
        }
        if !entity_exists_conn(&tx, child_id)? {
            return Err(DbError::NotFound(format!("entity {child_id}")));
        }
        if parent_id == child_id {
            return Err(DbError::RelationCycle {
                parent_id: parent_id.to_string(),
                child_id: child_id.to_string(),
            });
        }
        let reaches_parent: i64 = tx.query_row(
            "WITH RECURSIVE reachable(id) AS (
                 SELECT ?1
                 UNION
                 SELECT r.child_id
                 FROM entity_relations r
                 JOIN reachable ON r.parent_id = reachable.id
             )
             SELECT EXISTS(SELECT 1 FROM reachable WHERE id = ?2)",
            params![child_id, parent_id],
            |row| row.get(0),
        )?;
        if reaches_parent != 0 {
            return Err(DbError::RelationCycle {
                parent_id: parent_id.to_string(),
                child_id: child_id.to_string(),
            });
        }
        tx.execute(
            "INSERT INTO entity_relations (parent_id, child_id, rel_name)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(parent_id, child_id) DO UPDATE SET rel_name = excluded.rel_name",
            params![parent_id, child_id, rel_name],
        )?;
        tx.commit()?;
        Ok(EntityRelationRecord {
            parent_id: parent_id.to_string(),
            child_id: child_id.to_string(),
            rel_name: rel_name.to_string(),
        })
    }

    /// Remove one relation edge.
    pub fn remove_entity_relation(&self, parent_id: &str, child_id: &str) -> DbResult<bool> {
        let conn = self.lock()?;
        let deleted = conn.execute(
            "DELETE FROM entity_relations WHERE parent_id = ?1 AND child_id = ?2",
            params![parent_id, child_id],
        )?;
        Ok(deleted > 0)
    }

    /// List relations where `entity_id` is either the parent or the child.
    pub fn list_entity_relations(&self, entity_id: &str) -> DbResult<Vec<EntityRelationRecord>> {
        let conn = self.lock()?;
        let mut statement = conn.prepare(
            "SELECT parent_id, child_id, rel_name
             FROM entity_relations
             WHERE parent_id = ?1 OR child_id = ?1
             ORDER BY parent_id, child_id",
        )?;
        let rows = statement.query_map(params![entity_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        let mut relations = Vec::new();
        for row in rows {
            let (parent_id, child_id, rel_name) = row?;
            relations.push(EntityRelationRecord {
                parent_id,
                child_id,
                rel_name,
            });
        }
        Ok(relations)
    }

    /// List all entity relations ordered by `(parent_id, child_id)`.
    pub fn list_all_entity_relations(&self) -> DbResult<Vec<EntityRelationRecord>> {
        let conn = self.lock()?;
        let mut statement = conn.prepare(
            "SELECT parent_id, child_id, rel_name
             FROM entity_relations
             ORDER BY parent_id, child_id",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        let mut relations = Vec::new();
        for row in rows {
            let (parent_id, child_id, rel_name) = row?;
            relations.push(EntityRelationRecord {
                parent_id,
                child_id,
                rel_name,
            });
        }
        Ok(relations)
    }

    // ------------------------------------------------------------------
    // Trees and tree entries
    // ------------------------------------------------------------------

    /// Create a new read-only tree at the current time.
    pub fn create_tree(&self, name: &str) -> DbResult<TreeRecord> {
        self.create_tree_at(name, Utc::now())
    }

    /// Create a new read-only tree with an explicit timestamp.
    pub fn create_tree_at(&self, name: &str, at: DateTime<Utc>) -> DbResult<TreeRecord> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let record = create_tree_conn(&tx, name, at)?;
        tx.commit()?;
        Ok(record)
    }

    /// Return the existing tree with `name`, or create it if absent.
    pub fn ensure_tree(&self, name: &str) -> DbResult<TreeRecord> {
        self.ensure_tree_at(name, Utc::now())
    }

    /// Return the existing tree with `name`, or create it at `at` if absent.
    pub fn ensure_tree_at(&self, name: &str, at: DateTime<Utc>) -> DbResult<TreeRecord> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let record = match get_tree_by_name_conn(&tx, name)? {
            Some(existing) => existing,
            None => create_tree_conn(&tx, name, at)?,
        };
        tx.commit()?;
        Ok(record)
    }

    /// Fetch a tree by validated name.
    pub fn get_tree_by_name(&self, name: &str) -> DbResult<Option<TreeRecord>> {
        let conn = self.lock()?;
        get_tree_by_name_conn(&conn, name)
    }

    /// Fetch a tree by integer id.
    pub fn get_tree_by_id(&self, id: i64) -> DbResult<Option<TreeRecord>> {
        let conn = self.lock()?;
        get_tree_by_id_conn(&conn, id)
    }

    /// List all trees ordered by name.
    pub fn list_trees(&self) -> DbResult<Vec<TreeRecord>> {
        let conn = self.lock()?;
        list_trees_conn(&conn)
    }

    /// Insert or update a tree entry at the current time.
    ///
    /// `entity_id = None` records an empty directory. The tree must already
    /// exist; creating a tree never pre-populates `/inbox`.
    pub fn set_tree_entry(
        &self,
        tree_name: &str,
        virtual_path: &str,
        entity_id: Option<&str>,
    ) -> DbResult<TreeEntryRecord> {
        self.set_tree_entry_at(tree_name, virtual_path, entity_id, Utc::now())
    }

    /// Insert or update a tree entry with an explicit timestamp.
    pub fn set_tree_entry_at(
        &self,
        tree_name: &str,
        virtual_path: &str,
        entity_id: Option<&str>,
        at: DateTime<Utc>,
    ) -> DbResult<TreeEntryRecord> {
        validate_virtual_path(virtual_path)?;
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let tree_id = resolve_tree_id_conn(&tx, tree_name)?
            .ok_or_else(|| DbError::NotFound(format!("tree {tree_name}")))?;
        if let Some(entity_id) = entity_id {
            if !entity_exists_conn(&tx, entity_id)? {
                return Err(DbError::NotFound(format!("entity {entity_id}")));
            }
        }
        let updated_at = format_utc(at);
        tx.execute(
            "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(tree_id, virtual_path) DO UPDATE SET
                 entity_id = excluded.entity_id,
                 updated_at = excluded.updated_at",
            params![tree_id, virtual_path, entity_id, updated_at],
        )?;
        tx.commit()?;
        Ok(TreeEntryRecord {
            tree_id,
            virtual_path: virtual_path.to_string(),
            entity_id: entity_id.map(str::to_string),
            updated_at: at,
        })
    }

    /// Remove one tree entry (does not delete the entity or blob).
    pub fn remove_tree_entry(&self, tree_name: &str, virtual_path: &str) -> DbResult<bool> {
        validate_virtual_path(virtual_path)?;
        let conn = self.lock()?;
        let Some(tree_id) = resolve_tree_id_conn(&conn, tree_name)? else {
            return Ok(false);
        };
        let deleted = conn.execute(
            "DELETE FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2",
            params![tree_id, virtual_path],
        )?;
        Ok(deleted > 0)
    }

    /// Fetch one tree entry.
    pub fn get_tree_entry(
        &self,
        tree_name: &str,
        virtual_path: &str,
    ) -> DbResult<Option<TreeEntryRecord>> {
        validate_virtual_path(virtual_path)?;
        let conn = self.lock()?;
        let Some(tree_id) = resolve_tree_id_conn(&conn, tree_name)? else {
            return Ok(None);
        };
        get_tree_entry_by_ids_conn(&conn, tree_id, virtual_path)
    }

    /// List all entries in a tree ordered by `virtual_path`.
    pub fn list_tree_entries(&self, tree_name: &str) -> DbResult<Vec<TreeEntryRecord>> {
        let conn = self.lock()?;
        list_tree_entries_conn(&conn, tree_name)
    }

    /// List entries at `prefix` and below `prefix/`, or all entries when
    /// `prefix` is `None`/empty.
    pub fn list_tree_entries_with_prefix(
        &self,
        tree_name: &str,
        prefix: Option<&str>,
    ) -> DbResult<Vec<TreeEntryRecord>> {
        let prefix = match prefix {
            Some(prefix) if !prefix.is_empty() => {
                validate_virtual_path(prefix)?;
                Some(prefix.to_string())
            }
            _ => None,
        };
        let entries = self.list_tree_entries(tree_name)?;
        Ok(match prefix {
            None => entries,
            Some(prefix) => entries
                .into_iter()
                .filter(|entry| {
                    entry.virtual_path == prefix
                        || entry.virtual_path.starts_with(&format!("{prefix}/"))
                })
                .collect(),
        })
    }

    // ------------------------------------------------------------------
    // Ingest clues and mirror state
    // ------------------------------------------------------------------

    /// List all ingestion clues ordered by `ingested_at`, then id.
    pub fn list_ingest_clues(&self) -> DbResult<Vec<IngestClueRecord>> {
        let conn = self.lock()?;
        list_ingest_clues_conn(&conn, None)
    }

    /// List ingestion clues for one entity.
    pub fn list_ingest_clues_for_entity(&self, entity_id: &str) -> DbResult<Vec<IngestClueRecord>> {
        let conn = self.lock()?;
        list_ingest_clues_conn(&conn, Some(entity_id))
    }

    /// Fetch one ingestion clue by id.
    pub fn get_ingest_clue(&self, id: &str) -> DbResult<Option<IngestClueRecord>> {
        let conn = self.lock()?;
        let raw: Option<(String, String, String, String, String, String)> = conn
            .query_row(
                "SELECT id, entity_id, source_host, orig_path, mtime, ingested_at
                 FROM ingest_clues WHERE id = ?1",
                params![id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .optional()?;
        raw.map(ingest_clue_from_raw).transpose()
    }

    /// Fetch one mirror state row.
    pub fn get_mirror_state(
        &self,
        source_id: &str,
        rel_path: &str,
    ) -> DbResult<Option<MirrorStateRecord>> {
        let conn = self.lock()?;
        get_mirror_state_conn(&conn, source_id, rel_path)
    }

    /// List all mirror state rows for a source ordered by `rel_path`.
    pub fn list_mirror_state(&self, source_id: &str) -> DbResult<Vec<MirrorStateRecord>> {
        let conn = self.lock()?;
        let mut statement = conn.prepare(
            "SELECT source_id, rel_path, size, mtime, blob_hash, updated_at
             FROM mirror_state WHERE source_id = ?1 ORDER BY rel_path",
        )?;
        let rows = statement.query_map(params![source_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
            ))
        })?;
        let mut states = Vec::new();
        for row in rows {
            states.push(mirror_state_from_raw(row?)?);
        }
        Ok(states)
    }

    /// Return whether the recorded `(size, mtime)` for `(source_id, rel_path)`
    /// matches, meaning mirror ingestion may skip the file.
    pub fn is_mirror_unchanged(
        &self,
        source_id: &str,
        rel_path: &str,
        size: u64,
        mtime: DateTime<Utc>,
    ) -> DbResult<bool> {
        let Some(record) = self.get_mirror_state(source_id, rel_path)? else {
            return Ok(false);
        };
        Ok(record.size == size && record.mtime == mtime)
    }

    /// Insert or update a `mirror_state` row at the current time.
    pub fn upsert_mirror_state(&self, input: &MirrorStateInput) -> DbResult<MirrorStateRecord> {
        self.upsert_mirror_state_at(input, Utc::now())
    }

    /// Insert or update a `mirror_state` row with an explicit timestamp.
    pub fn upsert_mirror_state_at(
        &self,
        input: &MirrorStateInput,
        at: DateTime<Utc>,
    ) -> DbResult<MirrorStateRecord> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let record = upsert_mirror_state_conn(&tx, input, at)?;
        tx.commit()?;
        Ok(record)
    }

    /// Remove one mirror state row.
    pub fn remove_mirror_state(&self, source_id: &str, rel_path: &str) -> DbResult<bool> {
        let conn = self.lock()?;
        let deleted = conn.execute(
            "DELETE FROM mirror_state WHERE source_id = ?1 AND rel_path = ?2",
            params![source_id, rel_path],
        )?;
        Ok(deleted > 0)
    }

    // ------------------------------------------------------------------
    // Batch ingestion transaction
    // ------------------------------------------------------------------

    /// Commit a batch of ingestion items in one SQLite transaction.
    ///
    /// Either every item commits or the whole batch rolls back on the first
    /// error. File items at an existing virtual path reuse the existing file
    /// entity, append a monotonically increasing `entity_versions` row, and
    /// update `entities`, `tree_entries`, and optional `mirror_state` /
    /// `ingest_clues` rows.
    pub fn ingest_batch(&self, items: &[IngestBatchItem]) -> DbResult<IngestBatchResult> {
        self.ingest_batch_at(items, Utc::now())
    }

    /// Same as [`MetaDb::ingest_batch`] with an explicit commit timestamp.
    pub fn ingest_batch_at(
        &self,
        items: &[IngestBatchItem],
        at: DateTime<Utc>,
    ) -> DbResult<IngestBatchResult> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let mut result = IngestBatchResult::default();
        for item in items {
            let outcome = ingest_item_conn(&tx, item, at)?;
            if item.blob_hash.is_some() {
                if outcome.blob_created {
                    result.blobs_created += 1;
                } else {
                    result.blobs_existing += 1;
                }
            }
            if outcome.entity_created {
                result.entities_created += 1;
            } else {
                result.entities_updated += 1;
            }
            if outcome.version.is_some() {
                result.versions_appended += 1;
            }
            if outcome.clue_id.is_some() {
                result.clues_recorded += 1;
            }
            if outcome.mirror_updated {
                result.mirror_states_updated += 1;
            }
            result.items.push(outcome);
        }
        tx.commit()?;
        Ok(result)
    }

    // ------------------------------------------------------------------
    // Orphan entity GC
    // ------------------------------------------------------------------

    /// List orphan entities: entities that do not appear in any
    /// `tree_entries` row and do not appear in any `entity_relations` row.
    pub fn list_orphan_entities(&self) -> DbResult<Vec<EntityRecord>> {
        let conn = self.lock()?;
        orphan_entities_conn(&conn)
    }

    /// Prune orphan entities older than `grace` relative to `now`.
    ///
    /// When `prune_orphans` is `false` (the default expectation for GC), no
    /// entities are deleted. Orphans with `created_at >= now - grace` are
    /// always retained.
    pub fn gc_orphan_entities(
        &self,
        prune_orphans: bool,
        now: DateTime<Utc>,
        grace: Duration,
    ) -> DbResult<OrphanGcReport> {
        let conn = self.lock()?;
        self.refresh_vec_backend(&conn);
        let vec_backend = self.current_vec_backend();
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let orphans = orphan_entities_conn(&tx)?;
        let total_orphans = orphans.len();
        let cutoff = now
            .checked_sub_signed(grace)
            .unwrap_or(DateTime::<Utc>::MIN_UTC);
        let eligible: Vec<EntityRecord> = orphans
            .into_iter()
            .filter(|entity| entity.created_at < cutoff)
            .collect();
        let mut pruned_entities = 0usize;
        if prune_orphans {
            for entity in &eligible {
                if vec_backend == VecBackend::SqliteVec {
                    vec0_delete_conn(&tx, &entity.id)?;
                }
                tx.execute(
                    "DELETE FROM ai_semantics_embeddings WHERE entity_id = ?1",
                    params![entity.id],
                )?;
                tx.execute(
                    "DELETE FROM ai_semantics WHERE entity_id = ?1",
                    params![entity.id],
                )?;
                tx.execute(
                    "DELETE FROM entity_versions WHERE entity_id = ?1",
                    params![entity.id],
                )?;
                tx.execute(
                    "DELETE FROM ingest_clues WHERE entity_id = ?1",
                    params![entity.id],
                )?;
                tx.execute(
                    "DELETE FROM entity_relations WHERE parent_id = ?1 OR child_id = ?1",
                    params![entity.id],
                )?;
                tx.execute(
                    "DELETE FROM tree_entries WHERE entity_id = ?1",
                    params![entity.id],
                )?;
                tx.execute("DELETE FROM entities WHERE id = ?1", params![entity.id])?;
                pruned_entities += 1;
            }
        }
        tx.commit()?;
        Ok(OrphanGcReport {
            total_orphans,
            eligible_orphans: eligible.len(),
            pruned_entities,
        })
    }

    // ------------------------------------------------------------------
    // AI semantics and FTS5 search
    // ------------------------------------------------------------------

    /// Upsert an AI semantic row at the current time; FTS5 triggers sync the
    /// index automatically.
    pub fn upsert_ai_semantic(&self, input: &AiSemanticInput) -> DbResult<AiSemanticRecord> {
        self.upsert_ai_semantic_at(input, Utc::now())
    }

    /// Upsert an AI semantic row with an explicit timestamp.
    pub fn upsert_ai_semantic_at(
        &self,
        input: &AiSemanticInput,
        at: DateTime<Utc>,
    ) -> DbResult<AiSemanticRecord> {
        let conn = self.lock()?;
        if !entity_exists_conn(&conn, &input.entity_id)? {
            return Err(DbError::NotFound(format!("entity {}", input.entity_id)));
        }
        conn.execute(
            "INSERT INTO ai_semantics
                 (entity_id, description, tags_json, status, model, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(entity_id) DO UPDATE SET
                 description = excluded.description,
                 tags_json = excluded.tags_json,
                 status = excluded.status,
                 model = excluded.model,
                 updated_at = excluded.updated_at",
            params![
                input.entity_id,
                input.description,
                input.tags_json,
                input.status.as_str(),
                input.model,
                format_utc(at),
            ],
        )?;
        Ok(AiSemanticRecord {
            entity_id: input.entity_id.clone(),
            description: input.description.clone(),
            tags_json: input.tags_json.clone(),
            status: input.status,
            model: input.model.clone(),
            updated_at: at,
        })
    }

    /// Fetch one AI semantic row.
    pub fn get_ai_semantic(&self, entity_id: &str) -> DbResult<Option<AiSemanticRecord>> {
        let conn = self.lock()?;
        get_ai_semantic_conn(&conn, entity_id)
    }

    /// List all AI semantic rows ordered by `entity_id`.
    pub fn list_ai_semantics(&self) -> DbResult<Vec<AiSemanticRecord>> {
        let conn = self.lock()?;
        list_ai_semantics_conn(&conn, None)
    }

    /// List AI semantic rows with a given status.
    pub fn list_ai_semantics_by_status(
        &self,
        status: AiSemanticStatus,
    ) -> DbResult<Vec<AiSemanticRecord>> {
        let conn = self.lock()?;
        list_ai_semantics_conn(&conn, Some(status))
    }

    /// List AI semantic rows whose status is `pending`.
    pub fn list_ai_pending(&self) -> DbResult<Vec<AiSemanticRecord>> {
        self.list_ai_semantics_by_status(AiSemanticStatus::Pending)
    }

    /// Delete one AI semantic row; FTS5 triggers remove it from the index.
    pub fn delete_ai_semantic(&self, entity_id: &str) -> DbResult<bool> {
        let conn = self.lock()?;
        let deleted = conn.execute(
            "DELETE FROM ai_semantics WHERE entity_id = ?1",
            params![entity_id],
        )?;
        Ok(deleted > 0)
    }

    /// Search `ai_semantics.description` and `tags_json` through FTS5.
    ///
    /// `limit` defaults to `50` and is clamped to `1..=200`; the effective
    /// limit is returned in [`SemanticSearchResult::limit`].
    pub fn search_semantics(
        &self,
        query: &str,
        limit: Option<usize>,
    ) -> DbResult<SemanticSearchResult> {
        let effective_limit = clamp_search_limit(limit);
        let match_query = build_fts_match_query(query);
        if match_query.is_empty() {
            return Ok(SemanticSearchResult {
                limit: effective_limit,
                results: Vec::new(),
            });
        }
        let conn = self.lock()?;
        let mut statement = conn.prepare(
            "SELECT s.entity_id, s.description, s.tags_json, s.status, s.model, s.updated_at
             FROM ai_semantics_fts
             JOIN ai_semantics s ON s.entity_id = ai_semantics_fts.entity_id
             WHERE ai_semantics_fts MATCH ?1
             ORDER BY rank
             LIMIT ?2",
        )?;
        let rows = statement.query_map(params![match_query, effective_limit as i64], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, String>(5)?,
            ))
        })?;
        let mut results = Vec::new();
        for row in rows {
            let (entity_id, description, tags_json, status, model, updated_at) = row?;
            results.push(SemanticSearchHit {
                entity_id,
                description,
                tags_json,
                status: status.parse::<AiSemanticStatus>()?,
                model,
                updated_at: parse_utc(&updated_at, "ai_semantics.updated_at")?,
            });
        }
        Ok(SemanticSearchResult {
            limit: effective_limit,
            results,
        })
    }

    // ------------------------------------------------------------------
    // Embeddings and vector search
    // ------------------------------------------------------------------

    /// Store an embedding vector at the current time.
    pub fn store_embedding(
        &self,
        entity_id: &str,
        model: &str,
        embedding: &[f32],
    ) -> DbResult<AiSemanticEmbeddingRecord> {
        self.store_embedding_at(entity_id, model, embedding, Utc::now())
    }

    /// Store an embedding vector with an explicit timestamp.
    pub fn store_embedding_at(
        &self,
        entity_id: &str,
        model: &str,
        embedding: &[f32],
        at: DateTime<Utc>,
    ) -> DbResult<AiSemanticEmbeddingRecord> {
        let conn = self.lock()?;
        self.refresh_vec_backend(&conn);
        store_embedding_conn(
            &conn,
            self.current_vec_backend(),
            entity_id,
            model,
            embedding,
            at,
        )
    }

    /// Fetch one stored embedding.
    pub fn get_embedding(&self, entity_id: &str) -> DbResult<Option<AiSemanticEmbeddingRecord>> {
        let conn = self.lock()?;
        get_embedding_conn(&conn, entity_id)
    }

    /// List all stored embeddings ordered by `entity_id`.
    pub fn list_embeddings(&self) -> DbResult<Vec<AiSemanticEmbeddingRecord>> {
        let conn = self.lock()?;
        let mut statement = conn.prepare(
            "SELECT entity_id, model, dim, embedding_f32, updated_at
             FROM ai_semantics_embeddings ORDER BY entity_id",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, Vec<u8>>(3)?,
                row.get::<_, String>(4)?,
            ))
        })?;
        let mut records = Vec::new();
        for row in rows {
            records.push(embedding_from_raw(row?)?);
        }
        Ok(records)
    }

    /// Delete one stored embedding.
    pub fn delete_embedding(&self, entity_id: &str) -> DbResult<bool> {
        let conn = self.lock()?;
        self.refresh_vec_backend(&conn);
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let deleted = tx.execute(
            "DELETE FROM ai_semantics_embeddings WHERE entity_id = ?1",
            params![entity_id],
        )?;
        if self.current_vec_backend() == VecBackend::SqliteVec {
            vec0_delete_conn(&tx, entity_id)?;
        }
        tx.commit()?;
        Ok(deleted > 0)
    }

    /// Search stored embeddings by cosine similarity.
    ///
    /// The query is L2-normalized first. Uses the `sqlite-vec` index when it
    /// is active and the query has [`VEC0_DIMENSION`] dimensions, otherwise
    /// falls back to exact cosine similarity over L2-normalized embeddings in
    /// `ai_semantics_embeddings.embedding_f32`.
    ///
    /// The vec0 candidate window is tie-aware: when the candidate at the
    /// `limit` boundary shares its distance with further rows, every tied row
    /// is fetched, hydrated, and re-ranked by exact cosine similarity with the
    /// deterministic `entity_id` tie-break. This keeps the `sqlite-vec` result
    /// identical to exact cosine search even at Top-K tie boundaries.
    pub fn search_vector(
        &self,
        query: &[f32],
        limit: Option<usize>,
    ) -> DbResult<VectorSearchResult> {
        let effective_limit = clamp_search_limit(limit);
        let query = normalize_embedding_f32(query)?;
        let conn = self.lock()?;
        self.refresh_vec_backend(&conn);
        if self.current_vec_backend() == VecBackend::SqliteVec && query.len() == VEC0_DIMENSION {
            let query_bytes = encode_embedding_f32_le(&query)?;
            match self.vec0_search_candidates(&conn, &query, &query_bytes, effective_limit) {
                Ok(candidates) => {
                    let entity_ids: Vec<String> = candidates
                        .into_iter()
                        .map(|candidate| candidate.entity_id)
                        .collect();
                    match vector_hits_for_ids_conn(&conn, &entity_ids, &query) {
                        Ok(mut results) => {
                            results.truncate(effective_limit);
                            return Ok(VectorSearchResult {
                                limit: effective_limit,
                                backend: VecBackend::SqliteVec,
                                results,
                            });
                        }
                        Err(error) => {
                            warn!("sqlite-vec result hydration failed, falling back to cosine: {error}");
                        }
                    }
                }
                Err(error) => {
                    warn!("sqlite-vec search failed, falling back to cosine: {error}");
                }
            }
        }
        let results = vector_search_fallback_conn(&conn, &query, effective_limit)?;
        Ok(VectorSearchResult {
            limit: effective_limit,
            backend: VecBackend::ExactCosine,
            results,
        })
    }

    /// Fetch the `sqlite-vec` candidate window for `limit` results, expanding
    /// past the boundary while further rows share the boundary distance.
    fn vec0_search_candidates(
        &self,
        conn: &Connection,
        query: &[f32],
        query_bytes: &[u8],
        limit: usize,
    ) -> DbResult<Vec<Vec0Candidate>> {
        let total: i64 = conn.query_row("SELECT COUNT(*) FROM ai_semantics_vec", [], |row| {
            row.get(0)
        })?;
        let total = usize::try_from(total)
            .map_err(|_| DbError::InvalidData(format!("negative vec0 row count {total}")))?;
        collect_vec0_candidates(total, limit, |k| {
            self.vec0_search_k(conn, query, query_bytes, k)
        })
    }

    fn vec0_search_k(
        &self,
        conn: &Connection,
        query: &[f32],
        query_bytes: &[u8],
        k: usize,
    ) -> DbResult<Vec<Vec0Candidate>> {
        let _ = query;
        #[cfg(any(test, feature = "test-util"))]
        {
            if self.allow_vec0_standin {
                return vec0_search_standin_conn(conn, query, k);
            }
        }
        vec0_search_conn(conn, query_bytes, k)
    }
}

// ----------------------------------------------------------------------
// Internal connection helpers
// ----------------------------------------------------------------------

fn configure_connection(conn: &Connection) -> DbResult<()> {
    // In-memory databases keep journal_mode = "memory"; file databases switch
    // to WAL. Both accept the statement without error.
    let _journal_mode: String =
        conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    conn.execute_batch(
        "PRAGMA synchronous = FULL;
         PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;",
    )?;
    Ok(())
}

struct VecSetupOutcome {
    backend: VecBackend,
    warning: Option<String>,
    retryable: bool,
}

fn configure_vec_extension(conn: &Connection, configured: Option<&Path>) -> VecSetupOutcome {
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
        let message = format!("sqlite-vec extension {} rejected: {error}", path.display());
        warn!("{message}");
        return cosine(Some(message), false);
    }

    let load_result: rusqlite::Result<()> = unsafe {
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
    if let Err(error) = load_result {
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
            let message = format!(
                "sqlite-vec extension {} loaded but vec0 setup failed: {error}",
                path.display()
            );
            warn!("{message}");
            cosine(Some(message), retryable)
        }
    }
}

fn is_sqlite_busy_or_locked(error: &DbError) -> bool {
    matches!(
        error,
        DbError::Sqlite(sqlite_error)
            if matches!(
                sqlite_error.sqlite_error_code(),
                Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
            )
    )
}

fn vec0_table_exists(conn: &Connection) -> DbResult<bool> {
    let exists: i64 = conn.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM sqlite_master
             WHERE type = 'table' AND name = 'ai_semantics_vec'
         )",
        [],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

fn incompatible_vec0_schema(reason: impl Into<String>) -> DbError {
    DbError::InvalidData(format!(
        "incompatible ai_semantics_vec schema: {}; expected a vec0 virtual table with \
         entity_id TEXT and embedding float[{}]",
        reason.into(),
        VEC0_DIMENSION
    ))
}

fn parse_dimension_text(text: &str) -> Option<usize> {
    let digits = text.trim();
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse::<usize>().ok()
}

fn parse_float_dimension(decl_type: &str) -> Option<usize> {
    let lower = decl_type.trim().to_ascii_lowercase();
    let rest = lower.strip_prefix("float")?.trim_start();
    let rest = rest.strip_prefix('[')?;
    let end = rest.find(']')?;
    if !rest[end + 1..].trim().is_empty() {
        return None;
    }
    parse_dimension_text(&rest[..end])
}

fn is_identifier_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn embedding_dimension_from_sql(lower_sql: &str) -> Option<usize> {
    let bytes = lower_sql.as_bytes();
    let needle = "embedding";
    let mut search_from = 0usize;
    while let Some(relative) = lower_sql[search_from..].find(needle) {
        let position = search_from + relative;
        let start_ok = position == 0 || !is_identifier_byte(bytes[position - 1]);
        let mut after = position + needle.len();
        let end_ok = after >= bytes.len() || !is_identifier_byte(bytes[after]);
        if start_ok && end_ok {
            if after < bytes.len() && matches!(bytes[after], b'"' | b'`' | b']') {
                after += 1;
            }
            let rest = lower_sql[after..].trim_start();
            if let Some(rest) = rest.strip_prefix("float") {
                let rest = rest.trim_start();
                if let Some(rest) = rest.strip_prefix('[') {
                    if let Some(end) = rest.find(']') {
                        if let Some(dimension) = parse_dimension_text(&rest[..end]) {
                            return Some(dimension);
                        }
                    }
                }
            }
        }
        search_from = position + 1;
    }
    None
}

fn column_declared_type_from_sql<'a>(lower_sql: &'a str, column: &str) -> Option<&'a str> {
    let bytes = lower_sql.as_bytes();
    let mut search_from = 0usize;
    while let Some(relative) = lower_sql[search_from..].find(column) {
        let position = search_from + relative;
        let start_ok = position == 0 || !is_identifier_byte(bytes[position - 1]);
        let mut after = position + column.len();
        let end_ok = after >= bytes.len() || !is_identifier_byte(bytes[after]);
        if start_ok && end_ok {
            if after < bytes.len() && matches!(bytes[after], b'"' | b'`' | b']') {
                after += 1;
            }
            let rest = lower_sql[after..].trim_start();
            let type_len = rest
                .bytes()
                .take_while(|byte| is_identifier_byte(*byte))
                .count();
            if type_len > 0 {
                return Some(&rest[..type_len]);
            }
        }
        search_from = position + 1;
    }
    None
}

fn virtual_table_module(lower_sql: &str) -> Option<&str> {
    let bytes = lower_sql.as_bytes();
    let mut position = 0usize;
    while position < bytes.len() {
        let byte = bytes[position];
        if byte.is_ascii_whitespace() || matches!(byte, b'(' | b')' | b',' | b';') {
            position += 1;
            continue;
        }
        if matches!(byte, b'"' | b'`' | b'\'') {
            position += 1;
            while position < bytes.len() {
                if bytes[position] == byte {
                    if position + 1 < bytes.len() && bytes[position + 1] == byte {
                        position += 2;
                        continue;
                    }
                    position += 1;
                    break;
                }
                position += 1;
            }
            continue;
        }
        if byte == b'[' {
            position += 1;
            while position < bytes.len() && bytes[position] != b']' {
                position += 1;
            }
            if position < bytes.len() {
                position += 1;
            }
            continue;
        }
        if !is_identifier_byte(byte) {
            position += 1;
            continue;
        }
        let start = position;
        while position < bytes.len() && is_identifier_byte(bytes[position]) {
            position += 1;
        }
        if &lower_sql[start..position] != "using" {
            continue;
        }
        while position < bytes.len() && bytes[position].is_ascii_whitespace() {
            position += 1;
        }
        if position >= bytes.len() {
            return None;
        }
        let module_start = position;
        let quote = match bytes[position] {
            b'"' | b'`' | b'\'' => Some(bytes[position]),
            b'[' => Some(b']'),
            _ => None,
        };
        if let Some(closing) = quote {
            position += 1;
            let start = position;
            while position < bytes.len() && bytes[position] != closing {
                position += 1;
            }
            if position >= bytes.len() || position == start {
                return None;
            }
            return Some(&lower_sql[start..position]);
        }
        while position < bytes.len() && is_identifier_byte(bytes[position]) {
            position += 1;
        }
        if position == module_start {
            return None;
        }
        return Some(&lower_sql[module_start..position]);
    }
    None
}

fn validate_vec0_definition(sql: &str, columns: &[(String, String)]) -> DbResult<()> {
    validate_vec0_definition_impl(sql, columns, true)
}

fn validate_vec0_definition_impl(
    sql: &str,
    columns: &[(String, String)],
    require_virtual_table: bool,
) -> DbResult<()> {
    let sql_lower = sql.to_ascii_lowercase();
    let trimmed = sql_lower.trim_start();
    if require_virtual_table {
        let is_virtual_table = trimmed
            .strip_prefix("create virtual table")
            .is_some_and(|rest| rest.is_empty() || rest.as_bytes()[0].is_ascii_whitespace());
        if !is_virtual_table {
            return Err(incompatible_vec0_schema(format!(
                "table definition is not a CREATE VIRTUAL TABLE USING vec0 definition: {trimmed:?}"
            )));
        }
        match virtual_table_module(trimmed) {
            Some("vec0") => {}
            Some(module) => {
                return Err(incompatible_vec0_schema(format!(
                    "virtual table module {module:?} is not vec0"
                )));
            }
            None => {
                return Err(incompatible_vec0_schema(
                    "virtual table definition is missing USING vec0",
                ));
            }
        }
    } else {
        let is_plain_table = trimmed
            .strip_prefix("create table")
            .is_some_and(|rest| rest.is_empty() || rest.as_bytes()[0].is_ascii_whitespace());
        if !is_plain_table {
            return Err(incompatible_vec0_schema(
                "unexpected ai_semantics_vec table definition",
            ));
        }
    }
    if columns.len() != 2 {
        let names: Vec<&str> = columns.iter().map(|(name, _)| name.as_str()).collect();
        return Err(incompatible_vec0_schema(format!(
            "unexpected columns {names:?}; expected only entity_id and embedding"
        )));
    }
    let sql_lower = sql.to_ascii_lowercase();
    let entity_id = columns
        .iter()
        .find(|(name, _)| name == "entity_id")
        .ok_or_else(|| incompatible_vec0_schema("missing entity_id column"))?;
    // sqlite-vec declares its virtual table without SQLite column types
    // (`CREATE TABLE x("entity_id" primary key, "embedding", ...)`), so
    // `PRAGMA table_info` reports empty decltypes for both columns. Fall back
    // to the original CREATE VIRTUAL TABLE SQL stored in sqlite_master.
    let declared_entity_type = entity_id.1.trim();
    let sql_entity_type = column_declared_type_from_sql(&sql_lower, "entity_id");
    if !declared_entity_type.is_empty() {
        if let Some(from_sql) = sql_entity_type {
            if !declared_entity_type.eq_ignore_ascii_case(from_sql) {
                return Err(incompatible_vec0_schema(format!(
                    "ambiguous entity_id type ({declared_entity_type:?} in table_info vs \
                     {from_sql:?} in SQL)"
                )));
            }
        }
    }
    let entity_type = if declared_entity_type.is_empty() {
        sql_entity_type
    } else {
        Some(declared_entity_type)
    };
    let Some(entity_type) = entity_type else {
        return Err(incompatible_vec0_schema(format!(
            "entity_id column must be TEXT, found {:?}",
            entity_id.1
        )));
    };
    if !entity_type.eq_ignore_ascii_case("TEXT") {
        return Err(incompatible_vec0_schema(format!(
            "entity_id column must be TEXT, found {entity_type:?}"
        )));
    }
    let embedding = columns
        .iter()
        .find(|(name, _)| name == "embedding")
        .ok_or_else(|| incompatible_vec0_schema("missing embedding column"))?;
    let declared_dimension = parse_float_dimension(&embedding.1);
    let sql_dimension = embedding_dimension_from_sql(&sql_lower);
    if let (Some(declared), Some(from_sql)) = (declared_dimension, sql_dimension) {
        if declared != from_sql {
            return Err(incompatible_vec0_schema(format!(
                "ambiguous embedding dimension ({declared} in table_info vs {from_sql} in SQL)"
            )));
        }
    }
    let dimension = declared_dimension.or(sql_dimension).ok_or_else(|| {
        incompatible_vec0_schema(format!(
            "embedding column must be declared as float[{}], found {:?}",
            VEC0_DIMENSION, embedding.1
        ))
    })?;
    if dimension != VEC0_DIMENSION {
        return Err(incompatible_vec0_schema(format!(
            "embedding dimension {dimension} does not match required {}",
            VEC0_DIMENSION
        )));
    }
    Ok(())
}

fn load_vec0_table_definition(conn: &Connection) -> DbResult<(String, Vec<(String, String)>)> {
    let sql = conn
        .query_row(
            "SELECT sql FROM sqlite_master
             WHERE type = 'table' AND name = 'ai_semantics_vec'",
            [],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .ok_or_else(|| incompatible_vec0_schema("table definition is missing"))?
        .unwrap_or_default();
    let mut statement = conn.prepare("PRAGMA table_info(ai_semantics_vec)")?;
    let rows = statement.query_map([], |row| {
        Ok((row.get::<_, String>(1)?, row.get::<_, String>(2)?))
    })?;
    let mut columns = Vec::new();
    for row in rows {
        columns.push(row?);
    }
    Ok((sql, columns))
}

fn validate_vec0_table_schema(conn: &Connection) -> DbResult<()> {
    let (sql, columns) = load_vec0_table_definition(conn)?;
    validate_vec0_definition(&sql, &columns)
}

#[cfg(any(test, feature = "test-util"))]
fn validate_vec0_standin_table_schema(conn: &Connection) -> DbResult<()> {
    let (sql, columns) = load_vec0_table_definition(conn)?;
    validate_vec0_definition_impl(&sql, &columns, false)
}

/// Set up the optional `vec0` index idempotently and without dropping an
/// existing table.
///
/// Concurrent `snow ingest` / `snow watch` processes share this database, so
/// reopening must not run `DROP TABLE`/index rebuilds on every connection and
/// must never trust an existing table whose schema or embedding dimension is
/// incompatible with the fixed [`VEC0_DIMENSION`]-dimensional vec0 index.
///
/// Existing tables are validated before any write lock is taken. A short
/// `BEGIN IMMEDIATE` barrier waits for in-flight writers so the subsequent
/// read-only reconciliation plan observes their committed writes; the barrier
/// is rolled back before the comparison, which itself holds no write lock.
/// Only a missing index or an actual row diff enters the write transaction to
/// create or repair the index. On that repair path the reconciliation plan is
/// recomputed inside the `BEGIN IMMEDIATE` transaction, so the comparison does
/// read the base embeddings and index rows into memory while holding the write
/// lock; this is intentional so a concurrent writer cannot make a previously
/// computed plan stale. An already consistent index performs zero writes.
fn setup_vec0(conn: &Connection) -> DbResult<()> {
    setup_vec0_with_validator(conn, validate_vec0_table_schema)
}

fn setup_vec0_with_validator(
    conn: &Connection,
    validate: fn(&Connection) -> DbResult<()>,
) -> DbResult<()> {
    if vec0_table_exists(conn)? {
        validate(conn)?;
        // Barrier only: wait for an active writer so the read-only snapshot
        // below observes committed base-table writes, then release the write
        // lock before doing the O(n) comparison.
        let barrier = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
        barrier.rollback()?;
        if vec0_table_exists(conn)? {
            validate(conn)?;
            if plan_vec0_reconcile(conn)?.is_empty() {
                return Ok(());
            }
        }
    }

    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if !vec0_table_exists(&tx)? {
        let create_sql = format!(
            "CREATE VIRTUAL TABLE IF NOT EXISTS ai_semantics_vec USING vec0(
                 entity_id TEXT PRIMARY KEY,
                 embedding float[{}]
             );",
            VEC0_DIMENSION
        );
        tx.execute_batch(&create_sql)?;
    } else {
        validate(&tx)?;
    }
    reconcile_vec0_index(&tx)?;
    tx.commit()?;
    Ok(())
}

#[cfg(any(test, feature = "test-util"))]
fn setup_vec0_standin(conn: &Connection) -> DbResult<()> {
    setup_vec0_with_validator(conn, validate_vec0_standin_table_schema)
}

fn try_setup_vec0_nonblocking(conn: &Connection) -> DbResult<()> {
    try_setup_vec0_nonblocking_with(conn, setup_vec0)
}

fn try_setup_vec0_nonblocking_with(
    conn: &Connection,
    setup: fn(&Connection) -> DbResult<()>,
) -> DbResult<()> {
    let timeout_ms: i64 = conn.query_row("PRAGMA busy_timeout", [], |row| row.get(0))?;
    conn.busy_timeout(std::time::Duration::from_millis(0))?;
    let result = setup(conn);
    let restore_ms = u64::try_from(timeout_ms).unwrap_or(0);
    let restore = conn.busy_timeout(std::time::Duration::from_millis(restore_ms));
    if let Err(error) = restore {
        warn!("failed to restore SQLite busy_timeout after vec0 retry: {error}");
    }
    result
}

#[derive(Default)]
struct Vec0ReconcilePlan {
    stale: Vec<String>,
    upserts: Vec<(String, Vec<u8>)>,
}

impl Vec0ReconcilePlan {
    fn is_empty(&self) -> bool {
        self.stale.is_empty() && self.upserts.is_empty()
    }
}

fn plan_vec0_reconcile(conn: &Connection) -> DbResult<Vec0ReconcilePlan> {
    // Index rows are keyed by entity_id and carry the exact little-endian f32
    // bytes stored in `ai_semantics_embeddings`. Comparing both the key set
    // and the vector bytes makes reconciliation self-healing even when an
    // embedding was updated through a path that skipped the vec0 index (crash
    // window, no-vec-backend process, failed historical write).
    let mut existing = BTreeMap::<String, Vec<u8>>::new();
    {
        let mut statement = conn.prepare("SELECT entity_id, embedding FROM ai_semantics_vec")?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
        })?;
        for row in rows {
            let (entity_id, bytes) = row?;
            existing.insert(entity_id, bytes);
        }
    }

    let mut compatible = BTreeMap::<String, Vec<u8>>::new();
    {
        let mut statement = conn.prepare(
            "SELECT entity_id, dim, embedding_f32
             FROM ai_semantics_embeddings ORDER BY entity_id",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Vec<u8>>(2)?,
            ))
        })?;
        for row in rows {
            let (entity_id, dim, bytes) = row?;
            if dim == VEC0_DIMENSION as i64 && bytes.len() == VEC0_DIMENSION * 4 {
                compatible.insert(entity_id, bytes);
            }
        }
    }

    let mut plan = Vec0ReconcilePlan::default();
    for entity_id in existing.keys() {
        if !compatible.contains_key(entity_id) {
            plan.stale.push(entity_id.clone());
        }
    }
    for (entity_id, bytes) in &compatible {
        if existing.get(entity_id) != Some(bytes) {
            plan.upserts.push((entity_id.clone(), bytes.clone()));
        }
    }
    Ok(plan)
}

fn apply_vec0_reconcile(conn: &Connection, plan: &Vec0ReconcilePlan) -> DbResult<()> {
    for entity_id in &plan.stale {
        vec0_delete_conn(conn, entity_id)?;
    }
    for (entity_id, bytes) in &plan.upserts {
        vec0_upsert_conn(conn, entity_id, bytes)?;
    }
    Ok(())
}

fn reconcile_vec0_index(conn: &Connection) -> DbResult<()> {
    let plan = plan_vec0_reconcile(conn)?;
    apply_vec0_reconcile(conn, &plan)
}

fn vec0_upsert_conn(conn: &Connection, entity_id: &str, bytes: &[u8]) -> rusqlite::Result<()> {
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

fn vec0_delete_conn(conn: &Connection, entity_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM ai_semantics_vec WHERE entity_id = ?1",
        params![entity_id],
    )?;
    Ok(())
}

/// One `sqlite-vec` KNN candidate and its reported distance.
#[derive(Debug, Clone)]
struct Vec0Candidate {
    entity_id: String,
    distance: f64,
}

/// Relative error bound for `sqlite-vec`'s f32 L2 distance computation.
///
/// For unit vectors, summing at most 128 squared `f32` differences keeps the
/// relative error of the reported L2 distance below `1e-5`; this generous
/// bound leaves margin for SIMD/FMA rounding variants.
const VEC0_L2_RELATIVE_ERROR: f64 = 1e-3;

/// Conservative upper bound on one `f32` rounding step (ULP) of a cosine
/// score in `[-1.0, 1.0]`.
///
/// `f32::EPSILON` (`2^-23`) is twice the spacing just below `1.0`, so it is a
/// safe upper bound for every cosine score.
const VEC0_COSINE_F32_ULP: f64 = f32::EPSILON as f64;

/// Upper bound on the `vec0` L2 distance of any row whose exact cosine score,
/// rounded to `f32` like [`cosine_similarity`], could tie or beat the row at
/// `boundary_distance`.
///
/// Exact cosine search ranks by `f32`-rounded cosine similarity, while `vec0`
/// returns an `f32`-accumulated L2 distance. Two rows whose rounded cosine
/// scores are equal can therefore have exact cosines differing by up to one
/// `f32` ULP, and the corresponding L2 distances `sqrt(2 - 2*cos)` can differ
/// by up to `sqrt(2 * ULP)` near distance `0` (not a fixed absolute epsilon).
/// The relative term covers the `f32` distance-accumulation error.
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

/// Expand a `sqlite-vec` KNN window so every row that could reach the Top-K
/// boundary after exact cosine re-ranking is included.
///
/// `fetch(k)` returns up to `k` nearest rows ordered by ascending distance.
/// When the row just past `limit` has a distance within
/// [`vec0_distance_cutoff`] of the row at the `limit` boundary, more rows are
/// fetched (doubling up to `total`) until a strictly larger distance or the end
/// of the table is reached. The caller hydrates and re-ranks the returned
/// candidates with exact cosine similarity and the deterministic `entity_id`
/// tie-break.
fn collect_vec0_candidates(
    total: usize,
    limit: usize,
    mut fetch: impl FnMut(usize) -> DbResult<Vec<Vec0Candidate>>,
) -> DbResult<Vec<Vec0Candidate>> {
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

fn vec0_search_conn(
    conn: &Connection,
    query_bytes: &[u8],
    limit: usize,
) -> DbResult<Vec<Vec0Candidate>> {
    let mut statement = conn.prepare(
        "SELECT entity_id, distance
         FROM ai_semantics_vec
         WHERE embedding MATCH ?1 AND k = ?2
         ORDER BY distance",
    )?;
    let rows = statement.query_map(params![query_bytes, limit as i64], |row| {
        Ok(Vec0Candidate {
            entity_id: row.get(0)?,
            distance: row.get(1)?,
        })
    })?;
    let mut candidates = Vec::new();
    for row in rows {
        candidates.push(row?);
    }
    Ok(candidates)
}

/// Test-only stand-in for `vec0_search_conn` over an ordinary table.
///
/// Equal-distance ties are deliberately ordered by descending `entity_id` to
/// emulate `sqlite-vec`'s unspecified tie order and prove that
/// [`MetaDb::search_vector`] re-ranks candidates deterministically.
#[cfg(any(test, feature = "test-util"))]
fn vec0_search_standin_conn(
    conn: &Connection,
    query: &[f32],
    limit: usize,
) -> DbResult<Vec<Vec0Candidate>> {
    let mut statement = conn.prepare("SELECT entity_id, embedding FROM ai_semantics_vec")?;
    let rows = statement.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
    })?;
    let mut candidates = Vec::new();
    for row in rows {
        let (entity_id, bytes) = row?;
        let embedding = decode_embedding_f32_le(&bytes)?;
        if embedding.len() != query.len() {
            continue;
        }
        let distance = query
            .iter()
            .zip(embedding.iter())
            .map(|(left, right)| {
                let diff = f64::from(*left) - f64::from(*right);
                diff * diff
            })
            .sum::<f64>()
            .sqrt();
        candidates.push(Vec0Candidate {
            entity_id,
            distance,
        });
    }
    candidates.sort_by(|left, right| {
        left.distance
            .total_cmp(&right.distance)
            .then_with(|| right.entity_id.cmp(&left.entity_id))
    });
    candidates.truncate(limit);
    Ok(candidates)
}

fn store_embedding_conn(
    conn: &Connection,
    vec_backend: VecBackend,
    entity_id: &str,
    model: &str,
    embedding: &[f32],
    at: DateTime<Utc>,
) -> DbResult<AiSemanticEmbeddingRecord> {
    let embedding = normalize_embedding_f32(embedding)?;
    let bytes = encode_embedding_f32_le(&embedding)?;
    // The base table row and the optional vec0 index row are updated in one
    // transaction: either both reflect the new normalized vector or neither
    // changes and the error is returned to the caller.
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    if !entity_exists_conn(&tx, entity_id)? {
        return Err(DbError::NotFound(format!("entity {entity_id}")));
    }
    tx.execute(
        "INSERT INTO ai_semantics_embeddings
             (entity_id, model, dim, embedding_f32, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(entity_id) DO UPDATE SET
             model = excluded.model,
             dim = excluded.dim,
             embedding_f32 = excluded.embedding_f32,
             updated_at = excluded.updated_at",
        params![
            entity_id,
            model,
            embedding.len() as i64,
            &bytes,
            format_utc(at)
        ],
    )?;
    if vec_backend == VecBackend::SqliteVec {
        if embedding.len() == VEC0_DIMENSION {
            vec0_upsert_conn(&tx, entity_id, &bytes)?;
        } else {
            // Incompatible dimensions are not stored in the 128-dim index.
            vec0_delete_conn(&tx, entity_id)?;
        }
    }
    tx.commit()?;
    Ok(AiSemanticEmbeddingRecord {
        entity_id: entity_id.to_string(),
        model: model.to_string(),
        dim: embedding.len(),
        embedding,
        updated_at: at,
    })
}

fn table_exists(conn: &Connection, table: &str) -> DbResult<bool> {
    let exists: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        params![table],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

fn schema_version_conn(conn: &Connection) -> DbResult<u32> {
    if !table_exists(conn, "schema_migrations")? {
        return Ok(0);
    }
    let version: i64 = conn.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
        [],
        |row| row.get(0),
    )?;
    u32::try_from(version)
        .map_err(|_| DbError::InvalidData(format!("invalid schema version {version}")))
}

fn migrate_connection(conn: &Connection, at: DateTime<Utc>) -> DbResult<u32> {
    let current = schema_version_conn(conn)?;
    if current >= LATEST_SCHEMA_VERSION {
        return Ok(current);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    tx.execute_batch(SCHEMA_SQL)?;
    tx.execute(
        "INSERT OR IGNORE INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
        params![LATEST_SCHEMA_VERSION as i64, format_utc(at)],
    )?;
    tx.commit()?;
    schema_version_conn(conn)
}

fn size_to_i64(size: u64) -> DbResult<i64> {
    i64::try_from(size)
        .map_err(|_| DbError::InvalidData(format!("size {size} exceeds SQLite INTEGER")))
}

fn size_from_i64(size: i64) -> DbResult<u64> {
    u64::try_from(size).map_err(|_| DbError::InvalidData(format!("negative SQLite size {size}")))
}

fn parse_blob_hash_str(value: &str, field: &str) -> DbResult<BlobHash> {
    BlobHash::parse(value).map_err(|error| {
        DbError::InvalidData(format!("invalid blob hash in {field}: {value:?}: {error}"))
    })
}

fn validate_meta_json(meta_json: &str, kind: EntityKind) -> DbResult<(EntityMeta, String)> {
    let mut meta = EntityMeta::from_json_validated(meta_json, kind)?;
    meta.mtime = normalize_utc_text(&meta.mtime, "entities.meta_json.mtime")?;
    meta.validate(kind)?;
    let canonical = meta.to_json()?;
    Ok((meta, canonical))
}

fn validate_meta_stored(meta_json: &str, kind: EntityKind) -> DbResult<EntityMeta> {
    Ok(EntityMeta::from_json_validated(meta_json, kind)?)
}

fn validate_kind_blob_rule(kind: EntityKind, blob_hash: Option<&BlobHash>) -> DbResult<()> {
    if matches!(kind, EntityKind::Group | EntityKind::Symlink) && blob_hash.is_some() {
        return Err(DbError::InvalidData(format!(
            "{kind} entity must not carry a blob_hash"
        )));
    }
    Ok(())
}

fn entity_exists_conn(conn: &Connection, id: &str) -> DbResult<bool> {
    let exists: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM entities WHERE id = ?1)",
        params![id],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

fn get_raw_blob_conn(
    conn: &Connection,
    hash: &BlobHash,
) -> DbResult<Option<(String, i64, String, String)>> {
    Ok(conn
        .query_row(
            "SELECT hash, size, created_at, verified_at FROM blobs WHERE hash = ?1",
            params![hash.as_str()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?)
}

fn get_blob_conn(conn: &Connection, hash: &BlobHash) -> DbResult<Option<BlobRecord>> {
    match get_raw_blob_conn(conn, hash)? {
        Some((stored_hash, size, created_at, verified_at)) => {
            let parsed = parse_blob_hash_str(&stored_hash, "blobs.hash")?;
            Ok(Some(BlobRecord {
                hash: parsed,
                size: size_from_i64(size)?,
                created_at: parse_utc(&created_at, "blobs.created_at")?,
                verified_at: parse_utc(&verified_at, "blobs.verified_at")?,
            }))
        }
        None => Ok(None),
    }
}

fn ensure_blob_conn(
    conn: &Connection,
    hash: &BlobHash,
    size: u64,
    at: DateTime<Utc>,
) -> DbResult<(BlobRecord, bool)> {
    let size_i64 = size_to_i64(size)?;
    let timestamp = format_utc(at);
    if let Some((stored_hash, stored_size, created_at, _verified_at)) =
        get_raw_blob_conn(conn, hash)?
    {
        let stored_size = size_from_i64(stored_size)?;
        if stored_size != size {
            return Err(DbError::InvalidData(format!(
                "blob {hash} size mismatch: stored {stored_size}, supplied {size}"
            )));
        }
        conn.execute(
            "UPDATE blobs SET verified_at = ?1 WHERE hash = ?2",
            params![timestamp, hash.as_str()],
        )?;
        return Ok((
            BlobRecord {
                hash: parse_blob_hash_str(&stored_hash, "blobs.hash")?,
                size: stored_size,
                created_at: parse_utc(&created_at, "blobs.created_at")?,
                verified_at: at,
            },
            false,
        ));
    }
    conn.execute(
        "INSERT INTO blobs (hash, size, created_at, verified_at)
         VALUES (?1, ?2, ?3, ?3)",
        params![hash.as_str(), size_i64, timestamp],
    )?;
    Ok((
        BlobRecord {
            hash: hash.clone(),
            size,
            created_at: at,
            verified_at: at,
        },
        true,
    ))
}

fn list_blobs_conn(conn: &Connection) -> DbResult<Vec<BlobRecord>> {
    let mut statement =
        conn.prepare("SELECT hash, size, created_at, verified_at FROM blobs ORDER BY hash")?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let mut blobs = Vec::new();
    for row in rows {
        let (hash, size, created_at, verified_at) = row?;
        blobs.push(BlobRecord {
            hash: parse_blob_hash_str(&hash, "blobs.hash")?,
            size: size_from_i64(size)?,
            created_at: parse_utc(&created_at, "blobs.created_at")?,
            verified_at: parse_utc(&verified_at, "blobs.verified_at")?,
        });
    }
    Ok(blobs)
}

fn active_blob_hashes_conn(conn: &Connection) -> DbResult<BTreeSet<BlobHash>> {
    let mut statement = conn.prepare(
        "SELECT blob_hash FROM entities WHERE blob_hash IS NOT NULL
         UNION
         SELECT blob_hash FROM entity_versions WHERE blob_hash IS NOT NULL
         ORDER BY blob_hash",
    )?;
    let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
    let mut active = BTreeSet::new();
    for row in rows {
        let hash = row?;
        active.insert(parse_blob_hash_str(&hash, "active blob hash")?);
    }
    Ok(active)
}

fn entity_from_raw(
    raw: (String, String, Option<String>, String, String, String),
) -> DbResult<EntityRecord> {
    let (id, kind_text, blob_hash, meta_json, created_at, updated_at) = raw;
    let kind = kind_text.parse::<EntityKind>()?;
    let meta = validate_meta_stored(&meta_json, kind)?;
    let blob_hash = match blob_hash {
        Some(value) => Some(parse_blob_hash_str(&value, "entities.blob_hash")?),
        None => None,
    };
    Ok(EntityRecord {
        id,
        kind,
        blob_hash,
        meta,
        meta_json,
        created_at: parse_utc(&created_at, "entities.created_at")?,
        updated_at: parse_utc(&updated_at, "entities.updated_at")?,
    })
}

fn get_entity_conn(conn: &Connection, id: &str) -> DbResult<Option<EntityRecord>> {
    let raw: Option<(String, String, Option<String>, String, String, String)> = conn
        .query_row(
            "SELECT id, kind, blob_hash, meta_json, created_at, updated_at
             FROM entities WHERE id = ?1",
            params![id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?;
    raw.map(entity_from_raw).transpose()
}

fn list_entities_conn(conn: &Connection) -> DbResult<Vec<EntityRecord>> {
    let mut statement = conn.prepare(
        "SELECT id, kind, blob_hash, meta_json, created_at, updated_at
         FROM entities ORDER BY id",
    )?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, String>(5)?,
        ))
    })?;
    let mut entities = Vec::new();
    for row in rows {
        entities.push(entity_from_raw(row?)?);
    }
    Ok(entities)
}

fn create_entity_conn(
    conn: &Connection,
    input: &NewEntityInput,
    at: DateTime<Utc>,
) -> DbResult<EntityRecord> {
    let id = match &input.id {
        Some(id) if !id.trim().is_empty() => id.clone(),
        Some(_) => {
            return Err(DbError::InvalidData(
                "entity id must not be empty".to_string(),
            ))
        }
        None => new_entity_id(),
    };
    validate_kind_blob_rule(input.kind, input.blob_hash.as_ref())?;
    let (meta, canonical_meta_json) = validate_meta_json(&input.meta_json, input.kind)?;
    if let Some(blob_hash) = &input.blob_hash {
        if get_raw_blob_conn(conn, blob_hash)?.is_none() {
            return Err(DbError::NotFound(format!("blob {blob_hash}")));
        }
    }
    let timestamp = format_utc(at);
    conn.execute(
        "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?5)",
        params![
            id,
            input.kind.as_str(),
            input.blob_hash.as_ref().map(BlobHash::as_str),
            canonical_meta_json,
            timestamp
        ],
    )?;
    if input.kind == EntityKind::File {
        if let Some(blob_hash) = &input.blob_hash {
            conn.execute(
                "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
                 VALUES (?1, 1, ?2, ?3)",
                params![id, blob_hash.as_str(), timestamp],
            )?;
        }
    }
    Ok(EntityRecord {
        id,
        kind: input.kind,
        blob_hash: input.blob_hash.clone(),
        meta,
        meta_json: canonical_meta_json,
        created_at: at,
        updated_at: at,
    })
}

fn list_entity_versions_conn(
    conn: &Connection,
    entity_id: &str,
) -> DbResult<Vec<EntityVersionRecord>> {
    let mut statement = conn.prepare(
        "SELECT entity_id, version, blob_hash, created_at
         FROM entity_versions WHERE entity_id = ?1 ORDER BY version",
    )?;
    let rows = statement.query_map(params![entity_id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, i64>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let mut versions = Vec::new();
    for row in rows {
        let (entity_id, version, blob_hash, created_at) = row?;
        versions.push(EntityVersionRecord {
            entity_id,
            version,
            blob_hash: parse_blob_hash_str(&blob_hash, "entity_versions.blob_hash")?,
            created_at: parse_utc(&created_at, "entity_versions.created_at")?,
        });
    }
    Ok(versions)
}

fn tree_from_raw(raw: (i64, String, String)) -> DbResult<TreeRecord> {
    let (id, name, created_at) = raw;
    Ok(TreeRecord {
        id,
        name,
        created_at: parse_utc(&created_at, "trees.created_at")?,
    })
}

fn get_tree_by_name_conn(conn: &Connection, name: &str) -> DbResult<Option<TreeRecord>> {
    let raw: Option<(i64, String, String)> = conn
        .query_row(
            "SELECT id, name, created_at FROM trees WHERE name = ?1",
            params![name],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    raw.map(tree_from_raw).transpose()
}

fn get_tree_by_id_conn(conn: &Connection, id: i64) -> DbResult<Option<TreeRecord>> {
    let raw: Option<(i64, String, String)> = conn
        .query_row(
            "SELECT id, name, created_at FROM trees WHERE id = ?1",
            params![id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    raw.map(tree_from_raw).transpose()
}

fn list_trees_conn(conn: &Connection) -> DbResult<Vec<TreeRecord>> {
    let mut statement = conn.prepare("SELECT id, name, created_at FROM trees ORDER BY name")?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
        ))
    })?;
    let mut trees = Vec::new();
    for row in rows {
        trees.push(tree_from_raw(row?)?);
    }
    Ok(trees)
}

fn create_tree_conn(conn: &Connection, name: &str, at: DateTime<Utc>) -> DbResult<TreeRecord> {
    validate_tree_name(name)?;
    if get_tree_by_name_conn(conn, name)?.is_some() {
        return Err(DbError::InvalidData(format!("tree already exists: {name}")));
    }
    conn.execute(
        "INSERT INTO trees (name, created_at) VALUES (?1, ?2)",
        params![name, format_utc(at)],
    )?;
    let id = conn.last_insert_rowid();
    Ok(TreeRecord {
        id,
        name: name.to_string(),
        created_at: at,
    })
}

fn resolve_tree_id_conn(conn: &Connection, name: &str) -> DbResult<Option<i64>> {
    Ok(conn
        .query_row(
            "SELECT id FROM trees WHERE name = ?1",
            params![name],
            |row| row.get::<_, i64>(0),
        )
        .optional()?)
}

fn tree_entry_from_raw(raw: (i64, String, Option<String>, String)) -> DbResult<TreeEntryRecord> {
    let (tree_id, virtual_path, entity_id, updated_at) = raw;
    Ok(TreeEntryRecord {
        tree_id,
        virtual_path,
        entity_id,
        updated_at: parse_utc(&updated_at, "tree_entries.updated_at")?,
    })
}

fn get_tree_entry_by_ids_conn(
    conn: &Connection,
    tree_id: i64,
    virtual_path: &str,
) -> DbResult<Option<TreeEntryRecord>> {
    let raw: Option<(i64, String, Option<String>, String)> = conn
        .query_row(
            "SELECT tree_id, virtual_path, entity_id, updated_at
             FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2",
            params![tree_id, virtual_path],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    raw.map(tree_entry_from_raw).transpose()
}

fn list_tree_entries_conn(conn: &Connection, tree_name: &str) -> DbResult<Vec<TreeEntryRecord>> {
    let tree_id = resolve_tree_id_conn(conn, tree_name)?
        .ok_or_else(|| DbError::NotFound(format!("tree {tree_name}")))?;
    let mut statement = conn.prepare(
        "SELECT tree_id, virtual_path, entity_id, updated_at
         FROM tree_entries WHERE tree_id = ?1 ORDER BY virtual_path",
    )?;
    let rows = statement.query_map(params![tree_id], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let mut entries = Vec::new();
    for row in rows {
        entries.push(tree_entry_from_raw(row?)?);
    }
    Ok(entries)
}

fn ingest_clue_from_raw(
    raw: (String, String, String, String, String, String),
) -> DbResult<IngestClueRecord> {
    let (id, entity_id, source_host, orig_path, mtime, ingested_at) = raw;
    Ok(IngestClueRecord {
        id,
        entity_id,
        source_host,
        orig_path,
        mtime: parse_utc(&mtime, "ingest_clues.mtime")?,
        ingested_at: parse_utc(&ingested_at, "ingest_clues.ingested_at")?,
    })
}

fn list_ingest_clues_conn(
    conn: &Connection,
    entity_id: Option<&str>,
) -> DbResult<Vec<IngestClueRecord>> {
    let mut statement = conn.prepare(
        "SELECT id, entity_id, source_host, orig_path, mtime, ingested_at
         FROM ingest_clues
         WHERE (?1 IS NULL OR entity_id = ?1)
         ORDER BY ingested_at, id",
    )?;
    let rows = statement.query_map(params![entity_id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, String>(5)?,
        ))
    })?;
    let mut clues = Vec::new();
    for row in rows {
        clues.push(ingest_clue_from_raw(row?)?);
    }
    Ok(clues)
}

fn mirror_state_from_raw(
    raw: (String, String, i64, String, String, String),
) -> DbResult<MirrorStateRecord> {
    let (source_id, rel_path, size, mtime, blob_hash, updated_at) = raw;
    Ok(MirrorStateRecord {
        source_id,
        rel_path,
        size: size_from_i64(size)?,
        mtime: parse_utc(&mtime, "mirror_state.mtime")?,
        blob_hash: parse_blob_hash_str(&blob_hash, "mirror_state.blob_hash")?,
        updated_at: parse_utc(&updated_at, "mirror_state.updated_at")?,
    })
}

fn get_mirror_state_conn(
    conn: &Connection,
    source_id: &str,
    rel_path: &str,
) -> DbResult<Option<MirrorStateRecord>> {
    let raw: Option<(String, String, i64, String, String, String)> = conn
        .query_row(
            "SELECT source_id, rel_path, size, mtime, blob_hash, updated_at
             FROM mirror_state WHERE source_id = ?1 AND rel_path = ?2",
            params![source_id, rel_path],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?;
    raw.map(mirror_state_from_raw).transpose()
}

fn upsert_mirror_state_conn(
    conn: &Connection,
    input: &MirrorStateInput,
    at: DateTime<Utc>,
) -> DbResult<MirrorStateRecord> {
    if get_raw_blob_conn(conn, &input.blob_hash)?.is_none() {
        return Err(DbError::NotFound(format!("blob {}", input.blob_hash)));
    }
    let size_i64 = size_to_i64(input.size)?;
    let mtime = format_utc(input.mtime);
    let updated_at = format_utc(at);
    conn.execute(
        "INSERT INTO mirror_state
             (source_id, rel_path, size, mtime, blob_hash, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(source_id, rel_path) DO UPDATE SET
             size = excluded.size,
             mtime = excluded.mtime,
             blob_hash = excluded.blob_hash,
             updated_at = excluded.updated_at",
        params![
            input.source_id,
            input.rel_path,
            size_i64,
            mtime,
            input.blob_hash.as_str(),
            updated_at
        ],
    )?;
    Ok(MirrorStateRecord {
        source_id: input.source_id.clone(),
        rel_path: input.rel_path.clone(),
        size: input.size,
        mtime: input.mtime,
        blob_hash: input.blob_hash.clone(),
        updated_at: at,
    })
}

fn ingest_item_conn(
    conn: &Connection,
    item: &IngestBatchItem,
    at: DateTime<Utc>,
) -> DbResult<IngestItemOutcome> {
    validate_virtual_path(&item.virtual_path)?;
    let tree_id = resolve_tree_id_conn(conn, &item.tree_name)?
        .ok_or_else(|| DbError::NotFound(format!("tree {}", item.tree_name)))?;
    match item.kind {
        EntityKind::File => {
            if item.blob_hash.is_none() || item.blob_size.is_none() {
                return Err(DbError::InvalidData(format!(
                    "file ingest item for {} requires blob_hash and blob_size",
                    item.virtual_path
                )));
            }
        }
        EntityKind::Group | EntityKind::Symlink => {
            if item.blob_hash.is_some() || item.blob_size.is_some() {
                return Err(DbError::InvalidData(format!(
                    "non-file ingest item for {} must not carry blob data",
                    item.virtual_path
                )));
            }
        }
    }
    let (meta, canonical_meta_json) = validate_meta_json(&item.meta_json, item.kind)?;
    validate_kind_blob_rule(item.kind, item.blob_hash.as_ref())?;
    let blob_state = match (&item.blob_hash, item.blob_size) {
        (Some(hash), Some(size)) => Some(ensure_blob_conn(conn, hash, size, at)?),
        _ => None,
    };

    let existing_entity_id: Option<String> = conn
        .query_row(
            "SELECT entity_id FROM tree_entries WHERE tree_id = ?1 AND virtual_path = ?2",
            params![tree_id, item.virtual_path],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten();
    let existing_entity = match existing_entity_id.as_deref() {
        Some(entity_id) => get_entity_conn(conn, entity_id)?,
        None => None,
    };

    let timestamp = format_utc(at);
    let (entity_id, version, entity_created) = match existing_entity {
        Some(existing) if existing.kind == item.kind => {
            let entity_id = existing.id;
            match item.kind {
                EntityKind::File => {
                    let blob_hash = item
                        .blob_hash
                        .as_ref()
                        .expect("file ingest validated above");
                    let next_version: i64 = conn.query_row(
                        "SELECT COALESCE(MAX(version), 0) + 1
                         FROM entity_versions WHERE entity_id = ?1",
                        params![entity_id],
                        |row| row.get(0),
                    )?;
                    conn.execute(
                        "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
                         VALUES (?1, ?2, ?3, ?4)",
                        params![entity_id, next_version, blob_hash.as_str(), timestamp],
                    )?;
                    conn.execute(
                        "UPDATE entities
                         SET blob_hash = ?1, meta_json = ?2, updated_at = ?3
                         WHERE id = ?4",
                        params![
                            blob_hash.as_str(),
                            canonical_meta_json,
                            timestamp,
                            entity_id
                        ],
                    )?;
                    (entity_id, Some(next_version), false)
                }
                EntityKind::Group | EntityKind::Symlink => {
                    conn.execute(
                        "UPDATE entities SET meta_json = ?1, updated_at = ?2 WHERE id = ?3",
                        params![canonical_meta_json, timestamp, entity_id],
                    )?;
                    (entity_id, None, false)
                }
            }
        }
        _ => {
            let entity_id = new_entity_id();
            conn.execute(
                "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?5)",
                params![
                    entity_id,
                    item.kind.as_str(),
                    item.blob_hash.as_ref().map(BlobHash::as_str),
                    canonical_meta_json,
                    timestamp
                ],
            )?;
            let version = if item.kind == EntityKind::File {
                let blob_hash = item
                    .blob_hash
                    .as_ref()
                    .expect("file ingest validated above");
                conn.execute(
                    "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
                     VALUES (?1, 1, ?2, ?3)",
                    params![entity_id, blob_hash.as_str(), timestamp],
                )?;
                Some(1)
            } else {
                None
            };
            (entity_id, version, true)
        }
    };

    conn.execute(
        "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(tree_id, virtual_path) DO UPDATE SET
             entity_id = excluded.entity_id,
             updated_at = excluded.updated_at",
        params![tree_id, item.virtual_path, entity_id, timestamp],
    )?;

    let mut mirror_updated = false;
    if let (Some(source_id), Some(blob_hash), Some(size)) =
        (&item.source_id, &item.blob_hash, item.blob_size)
    {
        let rel_path = item
            .rel_path
            .as_deref()
            .filter(|path| !path.is_empty())
            .unwrap_or(&item.virtual_path);
        let mtime = match &item.clue {
            Some(clue) => clue.mtime,
            None => parse_utc(&meta.mtime, "entities.meta_json.mtime")?,
        };
        upsert_mirror_state_conn(
            conn,
            &MirrorStateInput {
                source_id: source_id.clone(),
                rel_path: rel_path.to_string(),
                size,
                mtime,
                blob_hash: blob_hash.clone(),
            },
            at,
        )?;
        mirror_updated = true;
    }

    let clue_id = match &item.clue {
        Some(clue) => {
            let id = generate_ulid();
            conn.execute(
                "INSERT INTO ingest_clues
                     (id, entity_id, source_host, orig_path, mtime, ingested_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    id,
                    entity_id,
                    clue.source_host,
                    clue.orig_path,
                    format_utc(clue.mtime),
                    timestamp
                ],
            )?;
            Some(id)
        }
        None => None,
    };

    Ok(IngestItemOutcome {
        virtual_path: item.virtual_path.clone(),
        entity_id,
        entity_created,
        version,
        blob_created: blob_state.as_ref().is_some_and(|(_, created)| *created),
        clue_id,
        mirror_updated,
    })
}

fn orphan_entities_conn(conn: &Connection) -> DbResult<Vec<EntityRecord>> {
    let mut statement = conn.prepare(
        "SELECT e.id, e.kind, e.blob_hash, e.meta_json, e.created_at, e.updated_at
         FROM entities e
         WHERE NOT EXISTS (
             SELECT 1 FROM tree_entries t WHERE t.entity_id = e.id
         )
         AND NOT EXISTS (
             SELECT 1 FROM entity_relations r
             WHERE r.parent_id = e.id OR r.child_id = e.id
         )
         ORDER BY e.id",
    )?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, String>(4)?,
            row.get::<_, String>(5)?,
        ))
    })?;
    let mut entities = Vec::new();
    for row in rows {
        entities.push(entity_from_raw(row?)?);
    }
    Ok(entities)
}

type RawAiSemantic = (
    String,
    Option<String>,
    Option<String>,
    String,
    Option<String>,
    String,
);

fn ai_semantic_from_raw(raw: RawAiSemantic) -> DbResult<AiSemanticRecord> {
    let (entity_id, description, tags_json, status, model, updated_at) = raw;
    Ok(AiSemanticRecord {
        entity_id,
        description,
        tags_json,
        status: status.parse::<AiSemanticStatus>()?,
        model,
        updated_at: parse_utc(&updated_at, "ai_semantics.updated_at")?,
    })
}

fn get_ai_semantic_conn(conn: &Connection, entity_id: &str) -> DbResult<Option<AiSemanticRecord>> {
    let raw: Option<RawAiSemantic> = conn
        .query_row(
            "SELECT entity_id, description, tags_json, status, model, updated_at
             FROM ai_semantics WHERE entity_id = ?1",
            params![entity_id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .optional()?;
    raw.map(ai_semantic_from_raw).transpose()
}

fn list_ai_semantics_conn(
    conn: &Connection,
    status: Option<AiSemanticStatus>,
) -> DbResult<Vec<AiSemanticRecord>> {
    let mut statement = conn.prepare(
        "SELECT entity_id, description, tags_json, status, model, updated_at
         FROM ai_semantics
         WHERE (?1 IS NULL OR status = ?1)
         ORDER BY entity_id",
    )?;
    let rows = statement.query_map(params![status.map(AiSemanticStatus::as_str)], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
            row.get::<_, String>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, String>(5)?,
        ))
    })?;
    let mut records = Vec::new();
    for row in rows {
        records.push(ai_semantic_from_raw(row?)?);
    }
    Ok(records)
}

fn embedding_from_raw(
    raw: (String, String, i64, Vec<u8>, String),
) -> DbResult<AiSemanticEmbeddingRecord> {
    let (entity_id, model, dim, bytes, updated_at) = raw;
    let dim = usize::try_from(dim)
        .map_err(|_| DbError::InvalidData(format!("invalid embedding dim {dim}")))?;
    if dim == 0 {
        return Err(DbError::InvalidData(
            "embedding dim must be positive".to_string(),
        ));
    }
    let embedding = decode_embedding_f32_le(&bytes)?;
    if embedding.len() != dim {
        return Err(DbError::InvalidData(format!(
            "embedding for {entity_id} has dim {dim} but {} values",
            embedding.len()
        )));
    }
    Ok(AiSemanticEmbeddingRecord {
        entity_id,
        model,
        dim,
        embedding,
        updated_at: parse_utc(&updated_at, "ai_semantics_embeddings.updated_at")?,
    })
}

fn get_embedding_conn(
    conn: &Connection,
    entity_id: &str,
) -> DbResult<Option<AiSemanticEmbeddingRecord>> {
    let raw: Option<(String, String, i64, Vec<u8>, String)> = conn
        .query_row(
            "SELECT entity_id, model, dim, embedding_f32, updated_at
             FROM ai_semantics_embeddings WHERE entity_id = ?1",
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
        )
        .optional()?;
    raw.map(embedding_from_raw).transpose()
}

fn vector_hits_for_ids_conn(
    conn: &Connection,
    entity_ids: &[String],
    query: &[f32],
) -> DbResult<Vec<VectorSearchHit>> {
    let mut hits = Vec::new();
    for entity_id in entity_ids {
        let Some(embedding) = get_embedding_conn(conn, entity_id)? else {
            continue;
        };
        if embedding.embedding.len() != query.len() {
            continue;
        }
        let semantic = get_ai_semantic_conn(conn, entity_id)?;
        let score = cosine_similarity(query, &embedding.embedding);
        let (description, tags_json, status, semantic_model) = match semantic {
            Some(semantic) => (
                semantic.description,
                semantic.tags_json,
                Some(semantic.status),
                semantic.model,
            ),
            None => (None, None, None, None),
        };
        let model = semantic_model.or_else(|| Some(embedding.model.clone()));
        hits.push(VectorSearchHit {
            entity_id: entity_id.clone(),
            description,
            tags_json,
            status,
            model,
            embedding_model: embedding.model,
            score,
        });
    }
    hits.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.entity_id.cmp(&right.entity_id))
    });
    Ok(hits)
}

fn vector_search_fallback_conn(
    conn: &Connection,
    query: &[f32],
    limit: usize,
) -> DbResult<Vec<VectorSearchHit>> {
    let mut statement = conn.prepare(
        "SELECT e.entity_id, e.model, e.dim, e.embedding_f32,
                s.description, s.tags_json, s.status, s.model, s.updated_at
         FROM ai_semantics_embeddings e
         LEFT JOIN ai_semantics s ON s.entity_id = e.entity_id
         ORDER BY e.entity_id",
    )?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, Vec<u8>>(3)?,
            row.get::<_, Option<String>>(4)?,
            row.get::<_, Option<String>>(5)?,
            row.get::<_, Option<String>>(6)?,
            row.get::<_, Option<String>>(7)?,
            row.get::<_, Option<String>>(8)?,
        ))
    })?;
    let mut scored: Vec<VectorSearchHit> = Vec::new();
    for row in rows {
        let (
            entity_id,
            embedding_model,
            dim,
            bytes,
            description,
            tags_json,
            status,
            semantic_model,
            _updated_at,
        ) = row?;
        let dim = match usize::try_from(dim) {
            Ok(dim) => dim,
            Err(_) => {
                warn!("skipping embedding for {entity_id} with invalid dim {dim}");
                continue;
            }
        };
        let embedding = match decode_embedding_f32_le(&bytes) {
            Ok(embedding) => embedding,
            Err(error) => {
                warn!("skipping embedding for {entity_id}: {error}");
                continue;
            }
        };
        if dim == 0 || embedding.len() != dim || embedding.len() != query.len() {
            continue;
        }
        let status = match status {
            Some(value) => match value.parse::<AiSemanticStatus>() {
                Ok(status) => Some(status),
                Err(error) => {
                    warn!("skipping embedding for {entity_id}: {error}");
                    continue;
                }
            },
            None => None,
        };
        let score = cosine_similarity(query, &embedding);
        let model = semantic_model.or_else(|| Some(embedding_model.clone()));
        scored.push(VectorSearchHit {
            entity_id,
            description,
            tags_json,
            status,
            model,
            embedding_model,
            score,
        });
    }
    scored.sort_by(|left, right| {
        right
            .score
            .total_cmp(&left.score)
            .then_with(|| left.entity_id.cmp(&right.entity_id))
    });
    scored.truncate(limit);
    Ok(scored)
}

fn build_fts_match_query(query: &str) -> String {
    query
        .split_whitespace()
        .filter(|term| !term.is_empty())
        .map(|term| format!("\"{}\"", term.replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::params;

    fn test_vec128(second: f32) -> Vec<f32> {
        let mut values = vec![0.0f32; VEC0_DIMENSION];
        values[0] = 1.0;
        values[1] = second;
        values
    }

    fn normalized_bytes(values: &[f32]) -> Vec<u8> {
        encode_embedding_f32_le(&normalize_embedding_f32(values).unwrap()).unwrap()
    }

    #[test]
    fn collect_vec0_candidates_expands_top_k_boundary_ties() {
        let candidate = |id: &str, distance: f64| Vec0Candidate {
            entity_id: id.to_string(),
            distance,
        };

        // No tie at the boundary: one lookahead row is fetched and truncated.
        let rows_source = [
            candidate("a", 0.1),
            candidate("b", 0.2),
            candidate("c", 0.3),
        ];
        let mut calls = Vec::new();
        let rows = collect_vec0_candidates(5, 2, |k| {
            calls.push(k);
            Ok(rows_source.iter().take(k).cloned().collect())
        })
        .unwrap();
        assert_eq!(calls, vec![3]);
        assert_eq!(
            rows.iter()
                .map(|candidate| candidate.entity_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b"]
        );

        // Tie at the boundary: every tied row is fetched even past the first
        // lookahead window.
        let rows_source = [
            candidate("a", 0.1),
            candidate("b", 0.5),
            candidate("c", 0.5),
            candidate("d", 0.5),
            candidate("e", 0.9),
        ];
        let mut calls = Vec::new();
        let rows = collect_vec0_candidates(rows_source.len(), 2, |k| {
            calls.push(k);
            Ok(rows_source.iter().take(k).cloned().collect())
        })
        .unwrap();
        assert_eq!(calls, vec![3, 5]);
        assert_eq!(
            rows.iter()
                .map(|candidate| candidate.entity_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "c", "d"]
        );

        // Tie expands to the last tied row and stops at the first strictly
        // larger distance.
        let rows_source = [
            candidate("a", 0.1),
            candidate("b", 0.5),
            candidate("c", 0.5),
            candidate("d", 0.9),
        ];
        let mut calls = Vec::new();
        let rows = collect_vec0_candidates(rows_source.len(), 2, |k| {
            calls.push(k);
            Ok(rows_source.iter().take(k).cloned().collect())
        })
        .unwrap();
        assert_eq!(calls, vec![3, 4]);
        assert_eq!(
            rows.iter()
                .map(|candidate| candidate.entity_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );

        // Near-ties caused by f32 distance rounding are expanded too, while a
        // distance beyond the tie tolerance stops the expansion.
        let rows_source = [
            candidate("a", 0.1),
            candidate("b", 0.5),
            candidate("c", 0.5 + 1e-6),
            candidate("d", 0.5 + 1e-2),
        ];
        let mut calls = Vec::new();
        let rows = collect_vec0_candidates(rows_source.len(), 2, |k| {
            calls.push(k);
            Ok(rows_source.iter().take(k).cloned().collect())
        })
        .unwrap();
        assert_eq!(calls, vec![3, 4]);
        assert_eq!(
            rows.iter()
                .map(|candidate| candidate.entity_id.as_str())
                .collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );

        // limit >= total returns every row in one fetch.
        let mut calls = Vec::new();
        let rows = collect_vec0_candidates(rows_source.len(), 10, |k| {
            calls.push(k);
            Ok(rows_source.iter().take(k).cloned().collect())
        })
        .unwrap();
        assert_eq!(calls, vec![4]);
        assert_eq!(rows.len(), 4);

        // Empty table and zero limit never issue a query.
        let mut calls = 0usize;
        let rows = collect_vec0_candidates(0, 5, |_| {
            calls += 1;
            Ok(Vec::new())
        })
        .unwrap();
        assert!(rows.is_empty());
        assert_eq!(calls, 0);
    }

    #[test]
    fn vec0_distance_cutoff_covers_f32_rounded_cosine_ties() {
        // Two rows whose f32-rounded cosine is 1.0 can have L2 distances
        // differing by up to sqrt(2 * f32 ULP), not a fixed 1e-4 epsilon.
        let zero_cutoff = vec0_distance_cutoff(0.0);
        assert!(
            zero_cutoff >= 0.0002,
            "cutoff at distance 0 ({zero_cutoff}) must include a 0.0002 L2 near-tie"
        );
        assert!(zero_cutoff < 0.001);

        // Relative f32 accumulation error is covered away from zero.
        let boundary = 0.5;
        let cutoff = vec0_distance_cutoff(boundary);
        assert!(cutoff > boundary);
        assert!(cutoff >= boundary * (1.0 + 2.0 * VEC0_L2_RELATIVE_ERROR) - 1e-12);
        assert!(0.5 + 1e-6 <= cutoff);
        assert!(0.5 + 1e-2 > cutoff);

        // Non-finite input degrades to the zero-distance cutoff, never NaN.
        assert!(vec0_distance_cutoff(f64::NAN).is_finite());
        assert!(vec0_distance_cutoff(f64::INFINITY).is_finite());
    }

    #[test]
    fn vec0_search_standin_reports_euclidean_l2_distance() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE ai_semantics_vec (
                 entity_id TEXT PRIMARY KEY,
                 embedding float[2] NOT NULL
             );",
        )
        .unwrap();
        let stored = encode_embedding_f32_le(&[0.0, 1.0]).unwrap();
        conn.execute(
            "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
            params!["orthogonal", &stored],
        )
        .unwrap();

        let candidates = vec0_search_standin_conn(&conn, &[1.0, 0.0], 1).unwrap();
        assert_eq!(candidates.len(), 1);
        let expected = 2.0f64.sqrt();
        assert!(
            (candidates[0].distance - expected).abs() < 1e-9,
            "stand-in must return L2 distance {expected}, got {}",
            candidates[0].distance
        );
    }

    fn seed_vec_test_db() -> MetaDb {
        let db = MetaDb::open_in_memory().unwrap();
        let at = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let hash = BlobHash::sha256_from_bytes(b"vec0-regression");
        db.record_blob_at(&hash, 1, at).unwrap();
        let meta = r#"{"mtime":"2026-12-26T12:00:00.000000000Z","mode":420}"#;
        for id in ["vec-stable", "vec-missing", "vec-incompatible"] {
            db.create_entity_at(
                NewEntityInput::new(EntityKind::File, meta)
                    .with_id(id)
                    .with_blob_hash(hash.clone()),
                at,
            )
            .unwrap();
        }
        db.store_embedding_at("vec-stable", "external", &test_vec128(0.5), at)
            .unwrap();
        db.store_embedding_at("vec-missing", "external", &test_vec128(2.0), at)
            .unwrap();
        db.store_embedding_at("vec-incompatible", "custom", &[1.0, 2.0], at)
            .unwrap();
        db
    }

    #[test]
    fn setup_vec0_is_idempotent_and_never_drops_existing_index() {
        let db = seed_vec_test_db();
        let conn = db.conn.lock().unwrap();

        // Stand-in for the vec0 virtual table (the real extension is optional
        // and not present in this environment). If setup_vec0 still performed
        // `DROP TABLE` + `CREATE VIRTUAL TABLE ... USING vec0`, this test would
        // fail with "no such module: vec0".
        conn.execute_batch(
            "CREATE TABLE ai_semantics_vec (
                 entity_id TEXT PRIMARY KEY,
                 embedding float[128] NOT NULL
             );",
        )
        .unwrap();
        let stable_bytes = normalized_bytes(&test_vec128(0.5));
        let missing_bytes = normalized_bytes(&test_vec128(2.0));
        conn.execute(
            "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
            params!["vec-stable", &stable_bytes],
        )
        .unwrap();
        // Stale entry not backed by any base embedding, plus an entry backed by
        // an incompatible-dimension embedding.
        conn.execute(
            "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
            params!["vec-stale", vec![0u8; VEC0_DIMENSION * 4]],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
            params!["vec-incompatible", vec![0u8; VEC0_DIMENSION * 4]],
        )
        .unwrap();

        setup_vec0_standin(&conn).unwrap();

        let rows: Vec<(String, Vec<u8>)> = conn
            .prepare("SELECT entity_id, embedding FROM ai_semantics_vec ORDER BY entity_id")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        let ids: Vec<&str> = rows.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(ids, vec!["vec-missing", "vec-stable"]);
        assert_eq!(
            rows.iter().find(|(id, _)| id == "vec-stable").unwrap().1,
            stable_bytes,
            "existing compatible index row must be preserved untouched"
        );
        assert_eq!(
            rows.iter().find(|(id, _)| id == "vec-missing").unwrap().1,
            missing_bytes
        );

        // A second setup is a no-op (idempotent, no drop/recreate, zero writes).
        let changes_before = conn.total_changes();
        setup_vec0_standin(&conn).unwrap();
        assert_eq!(
            conn.total_changes(),
            changes_before,
            "a consistent index must not be rewritten"
        );
        let second_rows: Vec<(String, Vec<u8>)> = conn
            .prepare("SELECT entity_id, embedding FROM ai_semantics_vec ORDER BY entity_id")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(rows, second_rows);

        // Removing base embeddings reconciles the derived index on next open.
        conn.execute("DELETE FROM ai_semantics_embeddings", [])
            .unwrap();
        setup_vec0_standin(&conn).unwrap();
        let remaining: i64 = conn
            .query_row("SELECT COUNT(*) FROM ai_semantics_vec", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(remaining, 0);
    }

    #[test]
    fn setup_vec0_repairs_same_id_embedding_content_drift() {
        let db = seed_vec_test_db();
        let conn = db.conn.lock().unwrap();
        conn.execute_batch(
            "CREATE TABLE ai_semantics_vec (
                 entity_id TEXT PRIMARY KEY,
                 embedding float[128] NOT NULL
             );",
        )
        .unwrap();
        let stale_bytes = normalized_bytes(&test_vec128(3.0));
        let fresh_bytes = normalized_bytes(&test_vec128(0.5));
        assert_ne!(stale_bytes, fresh_bytes);
        conn.execute(
            "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
            params!["vec-stable", &stale_bytes],
        )
        .unwrap();

        setup_vec0_standin(&conn).unwrap();

        let repaired: Vec<u8> = conn
            .query_row(
                "SELECT embedding FROM ai_semantics_vec WHERE entity_id = 'vec-stable'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            repaired, fresh_bytes,
            "same entity_id whose base embedding changed must be rewritten in vec0"
        );

        let changes_before = conn.total_changes();
        setup_vec0_standin(&conn).unwrap();
        assert_eq!(
            conn.total_changes(),
            changes_before,
            "repaired index must be stable on subsequent opens"
        );
    }

    #[test]
    fn setup_vec0_waits_for_concurrent_writer_and_reads_fresh_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("race.sqlite");
        let db = MetaDb::open(&db_path).unwrap();
        let at = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let hash = BlobHash::sha256_from_bytes(b"vec0-race");
        db.record_blob_at(&hash, 1, at).unwrap();
        let meta = r#"{"mtime":"2026-12-26T12:00:00.000000000Z","mode":420}"#;
        db.create_entity_at(
            NewEntityInput::new(EntityKind::File, meta)
                .with_id("vec-race")
                .with_blob_hash(hash),
            at,
        )
        .unwrap();
        let old_vec = test_vec128(0.5);
        let new_vec = test_vec128(2.0);
        db.store_embedding_at("vec-race", "external", &old_vec, at)
            .unwrap();
        let old_bytes = normalized_bytes(&old_vec);
        let new_bytes = normalized_bytes(&new_vec);

        // Stand-in vec0 index still holds the OLD bytes while a concurrent
        // writer is about to update the base embedding to NEW bytes.
        db.with_raw_connection(|conn| {
            conn.execute_batch(
                "CREATE TABLE ai_semantics_vec (
                     entity_id TEXT PRIMARY KEY,
                     embedding float[128] NOT NULL
                 );",
            )?;
            conn.execute(
                "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
                params!["vec-race", &old_bytes],
            )?;
            Ok(())
        })
        .unwrap();

        let writer = Connection::open(&db_path).unwrap();
        configure_connection(&writer).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        writer
            .execute(
                "UPDATE ai_semantics_embeddings SET embedding_f32 = ?1
                 WHERE entity_id = 'vec-race'",
                params![&new_bytes],
            )
            .unwrap();

        let handle = std::thread::spawn(move || {
            db.with_raw_connection(|conn| {
                setup_vec0_standin(conn).map_err(|error| {
                    rusqlite::Error::SqliteFailure(
                        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
                        Some(error.to_string()),
                    )
                })
            })
            .unwrap();
        });
        // Give setup_vec0 time to hit BEGIN IMMEDIATE and wait on the writer.
        std::thread::sleep(std::time::Duration::from_millis(200));
        writer.execute_batch("COMMIT").unwrap();
        handle.join().unwrap();

        let verifier = Connection::open(&db_path).unwrap();
        configure_connection(&verifier).unwrap();
        let reconciled: Vec<u8> = verifier
            .query_row(
                "SELECT embedding FROM ai_semantics_vec WHERE entity_id = 'vec-race'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            reconciled, new_bytes,
            "reconcile must observe the committed concurrent write, not a stale pre-lock snapshot"
        );
    }

    #[test]
    fn embedding_store_and_delete_are_atomic_with_vec0_index() {
        let db = seed_vec_test_db();
        db.vec_state.set_backend(VecBackend::SqliteVec);
        let at = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let initial = test_vec128(0.5);
        let updated = test_vec128(2.0);
        let initial_bytes = normalized_bytes(&initial);

        {
            let conn = db.conn.lock().unwrap();
            conn.execute_batch(
                "CREATE TABLE ai_semantics_vec (
                     entity_id TEXT PRIMARY KEY,
                     embedding float[128] NOT NULL
                 );",
            )
            .unwrap();

            store_embedding_conn(
                &conn,
                VecBackend::SqliteVec,
                "vec-stable",
                "external",
                &initial,
                at,
            )
            .unwrap();
            let base: Vec<u8> = conn
                .query_row(
                    "SELECT embedding_f32 FROM ai_semantics_embeddings WHERE entity_id = 'vec-stable'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let index: Vec<u8> = conn
                .query_row(
                    "SELECT embedding FROM ai_semantics_vec WHERE entity_id = 'vec-stable'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(base, initial_bytes);
            assert_eq!(index, initial_bytes);

            // Failing vec0 upsert must roll back the base embedding update and
            // report the error instead of silently warning.
            conn.execute_batch(
                "CREATE TRIGGER fail_vec_insert BEFORE INSERT ON ai_semantics_vec
                 BEGIN SELECT RAISE(ABORT, 'simulated vec0 failure'); END;",
            )
            .unwrap();
            let error = store_embedding_conn(
                &conn,
                VecBackend::SqliteVec,
                "vec-stable",
                "external",
                &updated,
                at,
            )
            .unwrap_err();
            assert!(matches!(error, DbError::Sqlite(_)));
            let base_after: Vec<u8> = conn
                .query_row(
                    "SELECT embedding_f32 FROM ai_semantics_embeddings WHERE entity_id = 'vec-stable'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let index_after: Vec<u8> = conn
                .query_row(
                    "SELECT embedding FROM ai_semantics_vec WHERE entity_id = 'vec-stable'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(
                base_after, initial_bytes,
                "failed vec0 update must roll back the base embedding"
            );
            assert_eq!(index_after, initial_bytes);
            conn.execute_batch("DROP TRIGGER fail_vec_insert").unwrap();
        }

        // Failing vec0 delete during delete_embedding must roll back the base
        // delete too.
        db.with_raw_connection(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_vec_delete BEFORE DELETE ON ai_semantics_vec
                 BEGIN SELECT RAISE(ABORT, 'simulated vec0 delete failure'); END;",
            )
        })
        .unwrap();
        let error = db.delete_embedding("vec-stable").unwrap_err();
        assert!(matches!(error, DbError::Sqlite(_)));
        db.with_raw_connection(|conn| {
            let base_count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM ai_semantics_embeddings WHERE entity_id = 'vec-stable'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(base_count, 1, "failed index delete must keep the base row");
            let base_bytes: Vec<u8> = conn.query_row(
                "SELECT embedding_f32 FROM ai_semantics_embeddings WHERE entity_id = 'vec-stable'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(base_bytes, initial_bytes);
            conn.execute_batch("DROP TRIGGER fail_vec_delete")
        })
        .unwrap();

        assert!(db.delete_embedding("vec-stable").unwrap());
        db.with_raw_connection(|conn| {
            let base_count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM ai_semantics_embeddings WHERE entity_id = 'vec-stable'",
                [],
                |row| row.get(0),
            )?;
            let index_count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM ai_semantics_vec WHERE entity_id = 'vec-stable'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(base_count, 0);
            assert_eq!(index_count, 0);
            Ok(())
        })
        .unwrap();
    }

    #[test]
    fn vec0_schema_validation_handles_virtual_table_definitions_and_dimensions() {
        let columns = |entity_type: &str, embedding_type: &str| {
            vec![
                ("entity_id".to_string(), entity_type.to_string()),
                ("embedding".to_string(), embedding_type.to_string()),
            ]
        };
        let compatible = "CREATE VIRTUAL TABLE ai_semantics_vec USING vec0(
                 entity_id TEXT PRIMARY KEY,
                 embedding float[128]
             )";
        validate_vec0_definition(compatible, &columns("TEXT", "FLOAT[128]")).unwrap();

        // sqlite-vec may expose an empty decltype for virtual columns; the
        // CREATE VIRTUAL TABLE SQL still carries the declared dimension.
        validate_vec0_definition(compatible, &columns("TEXT", "")).unwrap();
        // Real sqlite-vec declares virtual columns without SQLite types
        // (CREATE TABLE x("entity_id" primary key, "embedding", ...)), so
        // PRAGMA table_info reports empty decltypes for both columns.
        validate_vec0_definition(compatible, &columns("", "")).unwrap();
        let quoted = r#"CREATE VIRTUAL TABLE ai_semantics_vec USING vec0(
                 entity_id TEXT PRIMARY KEY,
                 "embedding" float[128]
             )"#;
        validate_vec0_definition(quoted, &columns("TEXT", "")).unwrap();
        validate_vec0_definition(quoted, &columns("", "")).unwrap();
        let quoted_id = r#"CREATE VIRTUAL TABLE ai_semantics_vec USING vec0(
                 "entity_id" TEXT PRIMARY KEY,
                 "embedding" float[128]
             )"#;
        validate_vec0_definition(quoted_id, &columns("", "")).unwrap();
        // Legal single-line definitions put the column list directly after the
        // module name, without whitespace before `(`.
        let single_line = "CREATE VIRTUAL TABLE ai_semantics_vec USING vec0(entity_id TEXT PRIMARY KEY, embedding float[128])";
        validate_vec0_definition(single_line, &columns("TEXT", "FLOAT[128]")).unwrap();
        validate_vec0_definition(single_line, &columns("", "")).unwrap();
        let quoted_module = r#"CREATE VIRTUAL TABLE ai_semantics_vec USING "vec0"(entity_id TEXT PRIMARY KEY, embedding float[128])"#;
        validate_vec0_definition(quoted_module, &columns("TEXT", "FLOAT[128]")).unwrap();

        // Existing wrong-dimension virtual table (empty or populated) must be
        // rejected as incompatible rather than marked as the active backend.
        let wrong_dim = "CREATE VIRTUAL TABLE ai_semantics_vec USING vec0(
                 entity_id TEXT PRIMARY KEY,
                 embedding float[64]
             )";
        let error = validate_vec0_definition(wrong_dim, &columns("TEXT", "FLOAT[64]")).unwrap_err();
        assert!(matches!(error, DbError::InvalidData(_)));
        let message = error.to_string();
        assert!(message.contains("incompatible ai_semantics_vec schema"));
        assert!(message.contains("dimension 64"));
        assert!(message.contains("128"));
        // The realistic empty-decltype shape must still reject a wrong
        // dimension using the declaration stored in sqlite_master SQL.
        let error = validate_vec0_definition(wrong_dim, &columns("", "")).unwrap_err();
        assert!(error.to_string().contains("dimension 64"));

        let integer_id = "CREATE VIRTUAL TABLE ai_semantics_vec USING vec0(
                 entity_id INTEGER PRIMARY KEY,
                 embedding float[128]
             )";
        let error = validate_vec0_definition(integer_id, &columns("", "")).unwrap_err();
        assert!(error.to_string().contains("entity_id"));

        let wrong_module = "CREATE VIRTUAL TABLE ai_semantics_vec USING fts5(
                 entity_id,
                 embedding
             )";
        let error =
            validate_vec0_definition(wrong_module, &columns("TEXT", "FLOAT[128]")).unwrap_err();
        assert!(error.to_string().contains("fts5"));

        let blob_column = "CREATE VIRTUAL TABLE ai_semantics_vec USING vec0(
                 entity_id TEXT PRIMARY KEY,
                 embedding BLOB NOT NULL
             )";
        let error = validate_vec0_definition(blob_column, &columns("TEXT", "BLOB")).unwrap_err();
        assert!(error.to_string().contains("float[128]"));

        // An ordinary table is never a valid vec0 index, even when its column
        // types and dimension happen to match.
        let plain_table = "CREATE TABLE ai_semantics_vec (
                 entity_id TEXT PRIMARY KEY,
                 embedding float[128] NOT NULL
             )";
        let error =
            validate_vec0_definition(plain_table, &columns("TEXT", "FLOAT[128]")).unwrap_err();
        assert!(error.to_string().contains("not a CREATE VIRTUAL TABLE"));

        let ambiguous = "CREATE VIRTUAL TABLE ai_semantics_vec USING vec0(
                 entity_id TEXT PRIMARY KEY,
                 embedding float[128]
             )";
        let error = validate_vec0_definition(ambiguous, &columns("TEXT", "FLOAT[64]")).unwrap_err();
        assert!(error.to_string().contains("ambiguous"));

        let extra_column = vec![
            ("entity_id".to_string(), "TEXT".to_string()),
            ("embedding".to_string(), "FLOAT[128]".to_string()),
            ("required_extra".to_string(), "TEXT".to_string()),
        ];
        let error = validate_vec0_definition(compatible, &extra_column).unwrap_err();
        assert!(error.to_string().contains("unexpected columns"));
    }

    #[test]
    fn setup_vec0_rejects_incompatible_empty_index_without_touching_storage() {
        let db = MetaDb::open_in_memory().unwrap();
        let at = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let hash = BlobHash::sha256_from_bytes(b"vec0-incompatible");
        db.record_blob_at(&hash, 1, at).unwrap();
        let meta = r#"{"mtime":"2026-12-26T12:00:00.000000000Z","mode":420}"#;
        db.create_entity_at(
            NewEntityInput::new(EntityKind::File, meta)
                .with_id("vec-incompat")
                .with_blob_hash(hash),
            at,
        )
        .unwrap();

        // Existing index is not a compatible vec0 virtual table (an ordinary
        // table with a wrong embedding dimension must never be trusted or
        // modified). Previously reconcile succeeded and marked the backend
        // SqliteVec, after which the first valid 128-dim vector write failed
        // on the index insert.
        db.with_raw_connection(|conn| {
            conn.execute_batch(
                "CREATE TABLE ai_semantics_vec (
                     entity_id TEXT PRIMARY KEY,
                     embedding float[64] NOT NULL
                 );",
            )
        })
        .unwrap();

        let changes_before = db
            .with_raw_connection(|conn| Ok(conn.total_changes()))
            .unwrap();
        let error = {
            let conn = db.conn.lock().unwrap();
            setup_vec0(&conn).unwrap_err()
        };
        assert!(
            error
                .to_string()
                .contains("incompatible ai_semantics_vec schema"),
            "unexpected error: {error}"
        );
        db.with_raw_connection(|conn| {
            assert_eq!(conn.total_changes(), changes_before);
            let rows: i64 = conn.query_row("SELECT COUNT(*) FROM ai_semantics_vec", [], |row| {
                row.get(0)
            })?;
            assert_eq!(rows, 0, "incompatible index must be left untouched");
            let base: i64 =
                conn.query_row("SELECT COUNT(*) FROM ai_semantics_embeddings", [], |row| {
                    row.get(0)
                })?;
            assert_eq!(base, 0);
            Ok(())
        })
        .unwrap();

        // Cosine fallback still stores base embeddings normally.
        db.store_embedding_at("vec-incompat", "external", &test_vec128(0.5), at)
            .unwrap();
        assert!(db.get_embedding("vec-incompat").unwrap().is_some());
    }

    #[test]
    fn setup_vec0_rejects_ordinary_table_even_with_compatible_columns() {
        let db = MetaDb::open_in_memory().unwrap();
        db.with_raw_connection(|conn| {
            conn.execute_batch(
                "CREATE TABLE ai_semantics_vec (
                     entity_id TEXT PRIMARY KEY,
                     embedding float[128] NOT NULL
                 );",
            )?;
            conn.execute(
                "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
                params!["ordinary-row", vec![0u8; VEC0_DIMENSION * 4]],
            )?;
            Ok(())
        })
        .unwrap();

        let changes_before = db
            .with_raw_connection(|conn| Ok(conn.total_changes()))
            .unwrap();
        let error = {
            let conn = db.conn.lock().unwrap();
            setup_vec0(&conn).unwrap_err()
        };
        assert!(
            error
                .to_string()
                .contains("not a CREATE VIRTUAL TABLE USING vec0"),
            "unexpected error: {error}"
        );
        db.with_raw_connection(|conn| {
            assert_eq!(conn.total_changes(), changes_before);
            let rows: i64 = conn.query_row("SELECT COUNT(*) FROM ai_semantics_vec", [], |row| {
                row.get(0)
            })?;
            assert_eq!(rows, 1, "ordinary table must be left untouched");
            Ok(())
        })
        .unwrap();
        assert_eq!(db.vec_backend(), VecBackend::ExactCosine);
    }

    #[test]
    fn write_transactions_begin_immediate_and_do_not_hit_busy_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("concurrent-write.sqlite");
        let db = MetaDb::open(&db_path).unwrap();
        let at = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        db.create_tree_at("existing", at).unwrap();

        let writer = Connection::open(&db_path).unwrap();
        configure_connection(&writer).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        writer
            .execute(
                "INSERT INTO trees (name, created_at) VALUES (?1, ?2)",
                params!["other", format_utc(at)],
            )
            .unwrap();

        let worker_db = db.clone();
        let handle = std::thread::spawn(move || worker_db.ensure_tree_at("concurrent", at));
        // Ensure the worker reaches its transaction while the writer still
        // holds the lock. With a DEFERRED transaction the worker would read an
        // old snapshot, then fail with SQLITE_BUSY_SNAPSHOT when the writer
        // commits and it tries to upgrade to a write transaction.
        std::thread::sleep(std::time::Duration::from_millis(200));
        writer.execute_batch("COMMIT").unwrap();
        let tree = handle.join().unwrap().unwrap();
        assert_eq!(tree.name, "concurrent");
        assert!(db.get_tree_by_name("other").unwrap().is_some());
    }

    #[test]
    fn transient_vec0_setup_busy_recovers_without_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("retry.sqlite");
        let mut db = MetaDb::open(&db_path).unwrap();
        db.allow_vec0_standin = true;
        let at = DateTime::<Utc>::from_timestamp(1_800_000_000, 0).unwrap();
        let hash = BlobHash::sha256_from_bytes(b"vec0-retry");
        db.record_blob_at(&hash, 1, at).unwrap();
        let meta = r#"{"mtime":"2026-12-26T12:00:00.000000000Z","mode":420}"#;
        db.create_entity_at(
            NewEntityInput::new(EntityKind::File, meta)
                .with_id("vec-retry")
                .with_blob_hash(hash),
            at,
        )
        .unwrap();
        let old_vec = test_vec128(0.5);
        let new_vec = test_vec128(2.0);
        db.store_embedding_at("vec-retry", "external", &old_vec, at)
            .unwrap();
        let old_bytes = normalized_bytes(&old_vec);
        let new_bytes = normalized_bytes(&new_vec);
        db.with_raw_connection(|conn| {
            conn.execute_batch(
                "CREATE TABLE ai_semantics_vec (
                     entity_id TEXT PRIMARY KEY,
                     embedding float[128] NOT NULL
                 );",
            )?;
            conn.execute(
                "INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES (?1, ?2)",
                params!["vec-retry", &old_bytes],
            )?;
            Ok(())
        })
        .unwrap();

        // Simulate a loaded sqlite-vec extension whose startup reconciliation
        // timed out on a concurrent writer: handle starts on cosine fallback
        // with a retryable warning.
        db.vec_state.set_backend(VecBackend::ExactCosine);
        db.vec_state.retry_setup.store(true, Ordering::Release);
        db.extension_warning = Some("simulated sqlite-vec vec0 setup busy".to_string());

        let writer = Connection::open(&db_path).unwrap();
        configure_connection(&writer).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        writer
            .execute(
                "UPDATE ai_semantics_embeddings SET embedding_f32 = ?1
                 WHERE entity_id = 'vec-retry'",
                params![&new_bytes],
            )
            .unwrap();

        // While the writer still holds the lock, status checks must not block
        // or clear the fallback state.
        assert_eq!(db.vec_backend(), VecBackend::ExactCosine);
        assert!(db.extension_warning().is_some());
        assert_eq!(db.pragma_status().unwrap().busy_timeout, 5000);

        writer.execute_batch("COMMIT").unwrap();
        drop(writer);

        // After the writer commits, the same handle recovers to sqlite-vec,
        // reconciles the committed drift, and clears the fallback warning.
        assert_eq!(db.vec_backend(), VecBackend::SqliteVec);
        assert!(db.extension_warning().is_none());
        assert_eq!(db.pragma_status().unwrap().busy_timeout, 5000);
        let reconciled: Vec<u8> = db
            .with_raw_connection(|conn| {
                conn.query_row(
                    "SELECT embedding FROM ai_semantics_vec WHERE entity_id = 'vec-retry'",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(reconciled, new_bytes);
        assert_eq!(db.vec_backend(), VecBackend::SqliteVec);
    }
}
