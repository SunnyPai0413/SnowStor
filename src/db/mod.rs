//! Authoritative SQLite database: connection management, schema, shared helpers.
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use tracing::warn;

use crate::model::{
    BlobHash, BlobRecord, EntityKind, EntityMeta, EntityRecord, SchemaMigrationRecord,
    SqlitePragmaStatus, VecBackend,
};

pub mod batch;
pub mod embeddings;
pub mod entities;
pub mod records;
pub mod trees;
pub mod vec0;

pub use vec0::{
    cosine_similarity, decode_embedding_f32_le, encode_embedding_f32_le, normalize_embedding_f32,
    validate_embedding_vector, VEC0_DIMENSION,
};

pub fn default_orphan_grace() -> Duration {
    Duration::seconds(i64::try_from(crate::config::DEFAULT_ORPHAN_GRACE_SECS).unwrap_or(i64::MAX))
}

pub const LATEST_SCHEMA_VERSION: u32 = 1;
pub const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS blobs (hash TEXT PRIMARY KEY, size INTEGER NOT NULL CHECK(size >= 0), created_at TEXT NOT NULL, verified_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS entities (
    id TEXT PRIMARY KEY, kind TEXT NOT NULL CHECK(kind IN ('file', 'group', 'symlink')),
    blob_hash TEXT REFERENCES blobs(hash), meta_json TEXT NOT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
    CHECK ((kind = 'symlink' AND blob_hash IS NULL) OR (kind IN ('file', 'group')))
);
CREATE TABLE IF NOT EXISTS entity_versions (
    entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE, version INTEGER NOT NULL CHECK(version >= 1),
    blob_hash TEXT NOT NULL REFERENCES blobs(hash), created_at TEXT NOT NULL, PRIMARY KEY (entity_id, version)
);
CREATE TABLE IF NOT EXISTS entity_relations (
    parent_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE, child_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    rel_name TEXT NOT NULL, PRIMARY KEY (parent_id, child_id)
);
CREATE TABLE IF NOT EXISTS trees (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tree_entries (
    tree_id INTEGER NOT NULL REFERENCES trees(id) ON DELETE CASCADE, virtual_path TEXT NOT NULL,
    entity_id TEXT REFERENCES entities(id), updated_at TEXT NOT NULL, PRIMARY KEY (tree_id, virtual_path)
);
CREATE TABLE IF NOT EXISTS ingest_clues (
    id TEXT PRIMARY KEY, entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    source_host TEXT NOT NULL, orig_path TEXT NOT NULL, mtime TEXT NOT NULL, ingested_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS mirror_state (
    source_id TEXT NOT NULL, rel_path TEXT NOT NULL, size INTEGER NOT NULL CHECK(size >= 0), mtime TEXT NOT NULL,
    blob_hash TEXT NOT NULL REFERENCES blobs(hash) ON DELETE CASCADE, updated_at TEXT NOT NULL, PRIMARY KEY (source_id, rel_path)
);
CREATE TABLE IF NOT EXISTS ai_semantics (
    entity_id TEXT PRIMARY KEY REFERENCES entities(id) ON DELETE CASCADE, description TEXT, tags_json TEXT,
    status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending', 'done', 'ignored')), model TEXT, updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ai_semantics_embeddings (
    entity_id TEXT PRIMARY KEY REFERENCES entities(id) ON DELETE CASCADE, model TEXT NOT NULL,
    dim INTEGER NOT NULL CHECK(dim > 0), embedding_f32 BLOB NOT NULL CHECK(length(embedding_f32) = dim * 4), updated_at TEXT NOT NULL
);
CREATE VIRTUAL TABLE IF NOT EXISTS ai_semantics_fts USING fts5(entity_id UNINDEXED, description, tags_json);
CREATE TRIGGER IF NOT EXISTS ai_semantics_fts_ai AFTER INSERT ON ai_semantics BEGIN
INSERT INTO ai_semantics_fts(rowid, entity_id, description, tags_json)
VALUES (new.rowid, new.entity_id, COALESCE(new.description, ''), COALESCE(new.tags_json, ''));
END;
CREATE TRIGGER IF NOT EXISTS ai_semantics_fts_ad AFTER DELETE ON ai_semantics BEGIN
DELETE FROM ai_semantics_fts WHERE rowid = old.rowid;
END;
CREATE TRIGGER IF NOT EXISTS ai_semantics_fts_au AFTER UPDATE ON ai_semantics BEGIN
DELETE FROM ai_semantics_fts WHERE rowid = old.rowid;
INSERT INTO ai_semantics_fts(rowid, entity_id, description, tags_json)
VALUES (new.rowid, new.entity_id, COALESCE(new.description, ''), COALESCE(new.tags_json, ''));
END;
CREATE INDEX IF NOT EXISTS idx_entities_blob_hash ON entities (blob_hash);
CREATE INDEX IF NOT EXISTS idx_entity_versions_blob_hash ON entity_versions (blob_hash);
CREATE INDEX IF NOT EXISTS idx_tree_entries_entity_id ON tree_entries (entity_id);
CREATE INDEX IF NOT EXISTS idx_entity_relations_child_id ON entity_relations (child_id);
CREATE INDEX IF NOT EXISTS idx_ingest_clues_entity_id ON ingest_clues (entity_id);
CREATE INDEX IF NOT EXISTS idx_ai_semantics_status ON ai_semantics (status);
"#;

#[derive(Clone)]
pub struct MetaDb {
    pub(super) conn: Arc<Mutex<Connection>>,
    pub(super) vec_state: Arc<VecState>,
    pub(super) extension_warning: Option<String>,
}

pub(super) struct VecState {
    backend: AtomicU8,
    retry_setup: AtomicBool,
    recovered: AtomicBool,
}
const VEC_COSINE: u8 = 0;
const VEC_SQLITE: u8 = 1;
impl VecState {
    fn new(backend: VecBackend, retry: bool) -> Self {
        let s = Self {
            backend: AtomicU8::new(VEC_COSINE),
            retry_setup: AtomicBool::new(retry),
            recovered: AtomicBool::new(false),
        };
        s.set_backend(backend);
        s
    }
    fn backend(&self) -> VecBackend {
        if self.backend.load(Ordering::Acquire) == VEC_SQLITE {
            VecBackend::SqliteVec
        } else {
            VecBackend::ExactCosine
        }
    }
    fn set_backend(&self, b: VecBackend) {
        let v = if b == VecBackend::SqliteVec {
            VEC_SQLITE
        } else {
            VEC_COSINE
        };
        self.backend.store(v, Ordering::Release);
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
pub fn validate_sqlite_vec_extension_path(path: &Path) -> Result<()> {
    let bad = |m: String| anyhow!("unsafe sqlite-vec extension path: {m}");
    let md = fs::symlink_metadata(path).map_err(|e| bad(format!("{}: {e}", path.display())))?;
    if !md.file_type().is_file() {
        return Err(bad(format!("{} is not a regular file", path.display())));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if md.permissions().mode() & 0o022 != 0 {
            return Err(bad(format!("{} is group/world writable", path.display())));
        }
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let canonical = fs::canonicalize(parent)
            .map_err(|e| bad(format!("parent {}: {e}", parent.display())))?;
        let pm = fs::metadata(&canonical)
            .map_err(|e| bad(format!("parent {}: {e}", canonical.display())))?;
        if !pm.is_dir() {
            return Err(bad(format!(
                "parent {} is not a directory",
                canonical.display()
            )));
        }
        if pm.permissions().mode() & 0o022 != 0 {
            return Err(bad(format!(
                "parent {} is group/world writable",
                canonical.display()
            )));
        }
    }
    Ok(())
}

fn open_connection(path: &Path) -> Result<Connection> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let conn = Connection::open(path)?;
    configure_connection(&conn)?;
    Ok(conn)
}

impl MetaDb {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_vec_extension(path, None)
    }
    pub fn open_with_vec_extension(
        path: impl AsRef<Path>,
        vec_path: Option<&Path>,
    ) -> Result<Self> {
        let conn = open_connection(path.as_ref())?;
        Self::from_configured_connection(conn, vec_path)
    }
    pub fn open_unmigrated(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self::raw_unmigrated(open_connection(path.as_ref())?))
    }
    pub fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with_vec_extension(None)
    }
    pub fn open_in_memory_with_vec_extension(vec_path: Option<&Path>) -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        configure_connection(&conn)?;
        Self::from_configured_connection(conn, vec_path)
    }
    pub fn open_in_memory_unmigrated() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        configure_connection(&conn)?;
        Ok(Self::raw_unmigrated(conn))
    }
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if !path.exists() {
            return Self::open_in_memory();
        }
        let encoded = path
            .to_string_lossy()
            .replace('%', "%25")
            .replace('?', "%3F")
            .replace('#', "%23")
            .replace(' ', "%20");
        let mut wal = path.as_os_str().to_os_string();
        wal.push("-wal");
        let mut shm = path.as_os_str().to_os_string();
        shm.push("-shm");
        let suffix = if Path::new(&wal).exists() && Path::new(&shm).exists() {
            ""
        } else {
            "&immutable=1"
        };
        let uri = format!("file:{encoded}?mode=ro{suffix}");
        let flags = rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
            | rusqlite::OpenFlags::SQLITE_OPEN_URI
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(&uri, flags)?;
        conn.execute_batch("PRAGMA busy_timeout = 5000; PRAGMA query_only = ON;")?;
        if !table_exists(&conn, "trees")? {
            return Self::open_in_memory();
        }
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            vec_state: Arc::new(VecState::new(VecBackend::ExactCosine, false)),
            extension_warning: None,
        })
    }
    fn raw_unmigrated(conn: Connection) -> Self {
        Self {
            conn: Arc::new(Mutex::new(conn)),
            vec_state: Arc::new(VecState::new(VecBackend::ExactCosine, false)),
            extension_warning: None,
        }
    }
    fn from_configured_connection(conn: Connection, vec_path: Option<&Path>) -> Result<Self> {
        migrate_connection(&conn)?;
        let outcome = vec0::configure_vec_extension(&conn, vec_path);
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            vec_state: Arc::new(VecState::new(outcome.backend, outcome.retryable)),
            extension_warning: outcome.warning,
        })
    }
    pub(super) fn lock(&self) -> Result<MutexGuard<'_, Connection>> {
        let guard = self.conn.lock();
        guard.map_err(|_| anyhow!("database lock poisoned"))
    }
    pub(super) fn with_tx<T>(&self, f: impl FnOnce(&Transaction) -> Result<T>) -> Result<T> {
        let conn = self.lock()?;
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let out = f(&tx)?;
        tx.commit()?;
        Ok(out)
    }
    pub(super) fn with_tx_refresh<T>(
        &self,
        f: impl FnOnce(&Transaction) -> Result<T>,
    ) -> Result<T> {
        let conn = self.lock()?;
        self.refresh_vec_backend(&conn);
        let tx = Transaction::new_unchecked(&conn, TransactionBehavior::Immediate)?;
        let out = f(&tx)?;
        tx.commit()?;
        Ok(out)
    }
    fn current_vec_backend(&self) -> VecBackend {
        self.vec_state.backend()
    }
    pub(super) fn refresh_vec_backend(&self, conn: &Connection) {
        if !self.vec_state.retry_setup.load(Ordering::Acquire) {
            return;
        }
        if self.current_vec_backend() == VecBackend::SqliteVec {
            self.vec_state.retry_setup.store(false, Ordering::Release);
            return;
        }
        match vec0::try_setup_vec0_nonblocking(conn) {
            Ok(()) => {
                self.vec_state.set_backend(VecBackend::SqliteVec);
                self.vec_state.retry_setup.store(false, Ordering::Release);
                self.vec_state.recovered.store(true, Ordering::Release);
            }
            Err(e) if vec0::is_sqlite_busy_or_locked(&e) => {}
            Err(e) => {
                self.vec_state.retry_setup.store(false, Ordering::Release);
                warn!("sqlite-vec retry failed, staying on exact cosine: {e}");
            }
        }
    }
    pub fn vec_backend(&self) -> VecBackend {
        if self.vec_state.retry_setup.load(Ordering::Acquire) {
            if let Ok(conn) = self.conn.try_lock() {
                self.refresh_vec_backend(&conn);
            }
        }
        self.current_vec_backend()
    }
    pub fn extension_warning(&self) -> Option<&str> {
        if self.vec_state.recovered.load(Ordering::Acquire) {
            None
        } else {
            self.extension_warning.as_deref()
        }
    }
    pub fn pragma_status(&self) -> Result<SqlitePragmaStatus> {
        let conn = self.lock()?;
        let journal_mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
        let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |r| r.get(0))?;
        let foreign_keys: i64 = conn.query_row("PRAGMA foreign_keys", [], |r| r.get(0))?;
        let busy_timeout: i64 = conn.query_row("PRAGMA busy_timeout", [], |r| r.get(0))?;
        Ok(SqlitePragmaStatus {
            journal_mode,
            synchronous,
            foreign_keys: foreign_keys != 0,
            busy_timeout,
        })
    }
    pub fn migrate(&self) -> Result<u32> {
        let conn = self.lock()?;
        migrate_connection(&conn)
    }
    pub fn schema_version(&self) -> Result<u32> {
        let conn = self.lock()?;
        schema_version_conn(&conn)
    }
    pub fn list_migrations(&self) -> Result<Vec<SchemaMigrationRecord>> {
        let conn = self.lock()?;
        if !table_exists(&conn, "schema_migrations")? {
            return Ok(Vec::new());
        }
        let rows = query_all(
            &conn,
            "SELECT version, applied_at FROM schema_migrations ORDER BY version",
            [],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )?;
        rows.into_iter()
            .map(|(v, at)| {
                Ok(SchemaMigrationRecord {
                    version: u32::try_from(v)
                        .map_err(|_| anyhow!("invalid database data: invalid migration {v}"))?,
                    applied_at: parse_utc(&at, "schema_migrations.applied_at")?,
                })
            })
            .collect()
    }
}

pub(super) fn configure_connection(conn: &Connection) -> Result<()> {
    let _: String = conn.query_row("PRAGMA journal_mode = WAL", [], |r| r.get(0))?;
    conn.execute_batch(
        "PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;",
    )?;
    Ok(())
}
fn table_exists(conn: &Connection, table: &str) -> Result<bool> {
    let exists: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        params![table],
        |r| r.get(0),
    )?;
    Ok(exists != 0)
}
fn schema_version_conn(conn: &Connection) -> Result<u32> {
    if !table_exists(conn, "schema_migrations")? {
        return Ok(0);
    }
    let v: i64 = conn.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
        [],
        |r| r.get(0),
    )?;
    u32::try_from(v).map_err(|_| anyhow!("invalid database data: invalid schema version {v}"))
}
fn migrate_connection(conn: &Connection) -> Result<u32> {
    let current = schema_version_conn(conn)?;
    if current >= LATEST_SCHEMA_VERSION {
        return Ok(current);
    }
    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
    tx.execute_batch(SCHEMA_SQL)?;
    tx.execute(
        "INSERT OR IGNORE INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
        params![LATEST_SCHEMA_VERSION as i64, format_utc(Utc::now())],
    )?;
    tx.commit()?;
    schema_version_conn(conn)
}

pub(super) fn format_utc(v: DateTime<Utc>) -> String {
    v.to_rfc3339_opts(SecondsFormat::Nanos, true)
}
pub(super) fn parse_utc(v: &str, field: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(v)
        .map(|p| p.with_timezone(&Utc))
        .map_err(|e| anyhow!("invalid database data: bad timestamp {field}: {v:?}: {e}"))
}
pub(super) fn size_to_i64(s: u64) -> Result<i64> {
    i64::try_from(s).map_err(|_| anyhow!("invalid database data: size {s} out of range"))
}
pub(super) fn size_from_i64(s: i64) -> Result<u64> {
    u64::try_from(s).map_err(|_| anyhow!("invalid database data: negative size {s}"))
}
pub(super) fn parse_blob_hash_str(v: &str, field: &str) -> Result<BlobHash> {
    BlobHash::parse(v)
        .map_err(|_| anyhow!("invalid database data: bad blob hash in {field}: {v:?}"))
}
pub(super) fn validate_meta_json(j: &str, kind: EntityKind) -> Result<(EntityMeta, String)> {
    let mut meta = EntityMeta::from_json_validated(j, kind)?;
    meta.mtime = format_utc(parse_utc(&meta.mtime, "entities.meta_json.mtime")?);
    meta.validate(kind)?;
    let canonical = meta.to_json()?;
    Ok((meta, canonical))
}
pub(super) fn validate_kind_blob_rule(kind: EntityKind, blob: Option<&BlobHash>) -> Result<()> {
    if matches!(kind, EntityKind::Group | EntityKind::Symlink) && blob.is_some() {
        bail!("invalid database data: {kind} entity must not carry a blob_hash");
    }
    Ok(())
}
pub(super) fn entity_exists_conn(conn: &Connection, id: &str) -> Result<bool> {
    let exists: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM entities WHERE id = ?1)",
        params![id],
        |r| r.get(0),
    )?;
    Ok(exists != 0)
}
pub(super) fn get_raw_blob_conn(
    conn: &Connection,
    hash: &BlobHash,
) -> Result<Option<(String, i64, String, String)>> {
    Ok(conn
        .query_row(
            "SELECT hash, size, created_at, verified_at FROM blobs WHERE hash = ?1",
            params![hash.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?)
}
pub(super) fn ensure_blob_conn(
    conn: &Connection,
    hash: &BlobHash,
    size: u64,
    at: DateTime<Utc>,
) -> Result<(BlobRecord, bool)> {
    let ts = format_utc(at);
    if let Some((raw_hash, raw_size, created, _)) = get_raw_blob_conn(conn, hash)? {
        let stored = size_from_i64(raw_size)?;
        if stored != size {
            bail!("invalid database data: blob {hash} size mismatch: {stored} vs {size}");
        }
        conn.execute(
            "UPDATE blobs SET verified_at = ?1 WHERE hash = ?2",
            params![ts, hash.as_str()],
        )?;
        return Ok((
            BlobRecord {
                hash: parse_blob_hash_str(&raw_hash, "blobs.hash")?,
                size: stored,
                created_at: parse_utc(&created, "blobs.created_at")?,
                verified_at: at,
            },
            false,
        ));
    }
    conn.execute(
        "INSERT INTO blobs (hash, size, created_at, verified_at) VALUES (?1, ?2, ?3, ?3)",
        params![hash.as_str(), size_to_i64(size)?, ts],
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
pub(super) fn get_entity_conn(conn: &Connection, id: &str) -> Result<Option<EntityRecord>> {
    let raw: Option<(String, String, Option<String>, String, String, String)> = conn
        .query_row(
            "SELECT id, kind, blob_hash, meta_json, created_at, updated_at FROM entities WHERE id = ?1",
            params![id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )
        .optional()?;
    raw.map(entity_from_raw).transpose()
}
pub(super) fn entity_from_raw(
    raw: (String, String, Option<String>, String, String, String),
) -> Result<EntityRecord> {
    let (id, kind_text, blob_text, meta_json, created_at, updated_at) = raw;
    let kind = kind_text.parse::<EntityKind>()?;
    let meta = EntityMeta::from_json_validated(&meta_json, kind)?;
    let blob_hash = match blob_text {
        Some(v) => Some(parse_blob_hash_str(&v, "entities.blob_hash")?),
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
pub(super) fn select_entity(
    r: &rusqlite::Row<'_>,
) -> rusqlite::Result<(String, String, Option<String>, String, String, String)> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
    ))
}

pub(super) fn collect_rows<T>(rows: impl Iterator<Item = rusqlite::Result<T>>) -> Result<Vec<T>> {
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}
pub(super) fn query_opt<T>(
    conn: &Connection,
    sql: &str,
    p: impl rusqlite::Params,
    f: impl FnOnce(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Option<T>> {
    Ok(conn.query_row(sql, p, f).optional()?)
}
pub(super) fn query_all<T>(
    conn: &Connection,
    sql: &str,
    p: impl rusqlite::Params,
    f: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    let mut st = conn.prepare(sql)?;
    let rows = st.query_map(p, f)?;
    collect_rows(rows)
}
