//! 唯一权威元数据账本（SQLite）：管连接打开、持久化 PRAGMA 核验、Schema v4 建表/迁移和事务辅助。
//! - 管什么：把所有表结构（实体/版本/关系/树/线索/Mirror/AI/暗号）收口在单个 SQLite 文件里。
//! - 会改哪里：只读写 `sqlite_path`（及其 `-wal`/`-shm`）；只有 `initialize` 允许建库或升级 Schema。
//! - 绝不会碰什么：`open_existing`/`open_readonly` 绝不自动建空库或回退内存库；遇到比当前程序更新的未来 Schema 一律拒绝。
use std::fs;
use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};

use crate::model::{
    validate_store_id, BlobHash, BlobRecord, EntityKind, EntityMeta, EntityRecord,
    SchemaMigrationRecord, SqlitePragmaStatus,
};

mod ai;
mod business;
mod entities;
mod sync;
mod trees;

pub(crate) use ai::validate_tags_json;
pub use ai::{
    cosine_similarity, decode_embedding_f32_le, encode_embedding_f32_le, normalize_embedding_f32,
    validate_embedding_vector,
};
pub use trees::{TreeItem, TreePlan};

pub fn default_orphan_grace() -> Duration {
    Duration::seconds(i64::try_from(crate::config::DEFAULT_ORPHAN_GRACE_SECS).unwrap_or(i64::MAX))
}

pub const LATEST_SCHEMA_VERSION: u32 = 4;

// 新库与升级路径共用同一份增量 SQL。
macro_rules! migration_v3 {
    () => {
        r#"
ALTER TABLE trees ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 0;
ALTER TABLE entities ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 0;
ALTER TABLE tree_entries ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 0;
ALTER TABLE entities ADD COLUMN detached_at TEXT;

CREATE TABLE IF NOT EXISTS recyclebin (
    tree_name TEXT NOT NULL, virtual_path TEXT NOT NULL, deleted_at TEXT NOT NULL,
    source_store_id TEXT NOT NULL, sync_seq INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tree_name, virtual_path)
);
CREATE INDEX IF NOT EXISTS idx_recyclebin_sync_seq ON recyclebin (sync_seq);
CREATE INDEX IF NOT EXISTS idx_trees_sync_seq ON trees (sync_seq);
CREATE INDEX IF NOT EXISTS idx_entities_sync_seq ON entities (sync_seq);
CREATE INDEX IF NOT EXISTS idx_tree_entries_sync_seq ON tree_entries (sync_seq);
"#
    };
}
macro_rules! migration_v4 {
    () => { r#"
ALTER TABLE entities ADD COLUMN peer_meta TEXT;
ALTER TABLE entities ADD COLUMN peer_ai TEXT;
ALTER TABLE entities ADD COLUMN peer_vector TEXT;
ALTER TABLE entity_relations ADD COLUMN peer_label TEXT;
ALTER TABLE blobs ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 0;
CREATE INDEX idx_blobs_sync_seq ON blobs(sync_seq);
ALTER TABLE recyclebin ADD COLUMN removed_id TEXT;
ALTER TABLE recyclebin ADD COLUMN removed_version INTEGER;
ALTER TABLE recyclebin ADD COLUMN removed_hash TEXT;
ALTER TABLE ingest_clues ADD COLUMN version INTEGER;
UPDATE ingest_clues SET version=(
    SELECT CASE WHEN COUNT(*)=1 THEN MIN(v.version) END FROM entity_versions v
    WHERE v.entity_id=ingest_clues.entity_id AND v.created_at=ingest_clues.ingested_at
);
ALTER TABLE entity_relations ADD COLUMN updated_at TEXT NOT NULL DEFAULT '1970-01-01T00:00:00.000000000Z';
ALTER TABLE entity_relations ADD COLUMN sync_seq INTEGER NOT NULL DEFAULT 0;
ALTER TABLE entity_relations ADD COLUMN active INTEGER NOT NULL DEFAULT 1;
CREATE INDEX idx_relations_sync_seq ON entity_relations(sync_seq);
CREATE INDEX idx_inactive_relations ON entity_relations(parent_id) WHERE active=0;
CREATE TABLE business_tombstones (
    kind TEXT NOT NULL CHECK(kind IN ('tree','relation','ai')),
    first_id TEXT NOT NULL, second_id TEXT NOT NULL, deleted_at TEXT NOT NULL,
    observed TEXT NOT NULL, sync_seq INTEGER NOT NULL,
    PRIMARY KEY(kind,first_id,second_id)
);
CREATE INDEX idx_business_tombstones_seq ON business_tombstones(sync_seq);
CREATE TABLE entity_supplements (
    entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    digest TEXT NOT NULL, data_json TEXT NOT NULL, PRIMARY KEY(entity_id,digest)
);
"# };
}

pub const SCHEMA_SQL: &str = concat!(
    r#"
CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS store_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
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
CREATE INDEX IF NOT EXISTS idx_mirror_state_blob_hash ON mirror_state (blob_hash);
"#,
    migration_v3!(),
    migration_v4!()
);

const MIGRATION_V2_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS store_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS idx_mirror_state_blob_hash ON mirror_state (blob_hash);
"#;

#[derive(Debug)]
pub struct MetaDb {
    pub(crate) conn: Mutex<Connection>,
    pub(crate) configured_embedding_dim: Option<usize>,
}

fn validate_embedding_dim(embedding_dim: Option<usize>) -> Result<()> {
    if embedding_dim == Some(0) {
        bail!("invalid embedding_dim: must be >= 1");
    }
    Ok(())
}

fn verify_pragma_i64(conn: &Connection, name: &str, expected: i64) -> Result<()> {
    let actual: i64 = conn.query_row(&format!("PRAGMA {name}"), [], |row| row.get(0))?;
    if actual != expected {
        bail!("database pragma verification failed: {name} = {actual}, expected {expected}");
    }
    Ok(())
}

fn configure_connection_pragmas(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "PRAGMA busy_timeout = 5000; PRAGMA foreign_keys = ON; PRAGMA synchronous = FULL;",
    )?;
    verify_pragma_i64(conn, "busy_timeout", 5000)?;
    verify_pragma_i64(conn, "foreign_keys", 1)?;
    verify_pragma_i64(conn, "synchronous", 2)?;
    Ok(())
}

/// 写连接配置：设完后必须逐项读回核对 `WAL`、`synchronous=FULL`、`foreign_keys=ON` 真实生效，绝不盲信语句没报错。
fn configure_write_connection(conn: &Connection) -> Result<()> {
    configure_connection_pragmas(conn)?;
    let journal_mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !journal_mode.eq_ignore_ascii_case("wal") {
        bail!("database pragma verification failed: journal_mode = {journal_mode:?}, expected WAL");
    }
    Ok(())
}

/// 在单个 `Immediate` 事务内把库初始化或从 v1/v2/v3 增量升级到 v4；若遇到比程序更新的未来版本直接拒绝，失败整库回滚。
fn migrate_to_latest(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current = schema_version_conn(&tx)?;
    if current > LATEST_SCHEMA_VERSION {
        bail!(
            "database schema version {current} is newer than supported {LATEST_SCHEMA_VERSION}; upgrade snowstor"
        );
    }
    if current == 0 {
        tx.execute_batch(SCHEMA_SQL)?;
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
            params![i64::from(LATEST_SCHEMA_VERSION), now_rfc3339()],
        )?;
    } else {
        for (version, sql) in [
            (2, MIGRATION_V2_SQL),
            (3, migration_v3!()),
            (4, migration_v4!()),
        ] {
            if current < version {
                tx.execute_batch(sql)?;
                tx.execute(
                    "INSERT INTO schema_migrations(version, applied_at) VALUES (?1, ?2)",
                    params![version, now_rfc3339()],
                )?;
            }
        }
    }
    tx.commit()?;
    let version = schema_version_conn(conn)?;
    if version != LATEST_SCHEMA_VERSION {
        bail!(
            "database migration failed: schema version {version}, expected {LATEST_SCHEMA_VERSION}"
        );
    }
    Ok(())
}

fn verify_latest_schema(conn: &Connection, path: &Path) -> Result<()> {
    if !table_exists(conn, "schema_migrations")? {
        bail!(
            "database {} is missing schema_migrations; run `snow migrate` first",
            path.display()
        );
    }
    let version = schema_version_conn(conn)?;
    if version < LATEST_SCHEMA_VERSION {
        bail!(
            "database {} schema version {version} is outdated (expected {LATEST_SCHEMA_VERSION}); run `snow migrate`",
            path.display()
        );
    }
    if version > LATEST_SCHEMA_VERSION {
        bail!(
            "database {} schema version {version} is newer than supported {LATEST_SCHEMA_VERSION}; upgrade snowstor",
            path.display()
        );
    }
    Ok(())
}

fn open_existing_connection(path: &Path, flags: OpenFlags) -> Result<Connection> {
    if !path.is_file() {
        bail!("database file not found: {}", path.display());
    }
    Ok(Connection::open_with_flags(path, flags)?)
}

impl MetaDb {
    fn from_connection(conn: Connection, embedding_dim: Option<usize>) -> Self {
        Self {
            conn: Mutex::new(conn),
            configured_embedding_dim: embedding_dim,
        }
    }

    /// 初始化/迁移专用入口（仅 `snow migrate` 调用）：允许建父目录与新库，校验 PRAGMA 并升级到最新 Schema v4。
    pub fn initialize(path: &Path, embedding_dim: Option<usize>) -> Result<Self> {
        validate_embedding_dim(embedding_dim)?;
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let mut conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        configure_write_connection(&conn)?;
        migrate_to_latest(&mut conn)?;
        Ok(Self::from_connection(conn, embedding_dim))
    }

    /// 正常读写打开已初始化数据库：不带 `SQLITE_OPEN_CREATE`，文件缺失或版本不是 v4 直接报错。
    pub fn open_existing(path: &Path, embedding_dim: Option<usize>) -> Result<Self> {
        validate_embedding_dim(embedding_dim)?;
        let conn = open_existing_connection(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        configure_write_connection(&conn)?;
        verify_latest_schema(&conn, path)?;
        Ok(Self::from_connection(conn, embedding_dim))
    }

    /// 严格只读打开数据库（供查询、导出与 `--dry-run` 用）：文件缺失或版本不对直接报错，绝不回退空内存库。
    pub fn open_readonly(path: &Path, embedding_dim: Option<usize>) -> Result<Self> {
        validate_embedding_dim(embedding_dim)?;
        let conn = open_existing_connection(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        configure_connection_pragmas(&conn)?;
        verify_latest_schema(&conn, path)?;
        Ok(Self::from_connection(conn, embedding_dim))
    }

    pub fn open_in_memory(embedding_dim: Option<usize>) -> Result<Self> {
        validate_embedding_dim(embedding_dim)?;
        let mut conn = Connection::open_in_memory()?;
        configure_connection_pragmas(&conn)?;
        migrate_to_latest(&mut conn)?;
        Ok(Self::from_connection(conn, embedding_dim))
    }

    pub(crate) fn lock(&self) -> Result<MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|_| anyhow!("database lock poisoned"))
    }

    pub(crate) fn with_conn<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let conn = self.lock()?;
        f(&conn)
    }

    /// 统一写事务封装：一律用 `TransactionBehavior::Immediate` 一开始就拿写锁，避免读写中途升级锁引发死锁。
    pub(crate) fn with_tx<T>(&self, f: impl FnOnce(&Transaction<'_>) -> Result<T>) -> Result<T> {
        let mut conn = self.lock()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = f(&tx)?;
        tx.commit()?;
        Ok(result)
    }

    pub fn pragma_status(&self) -> Result<SqlitePragmaStatus> {
        self.with_conn(|conn| {
            let journal_mode: String =
                conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
            let synchronous: i64 = conn.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
            let foreign_keys: i64 = conn.query_row("PRAGMA foreign_keys", [], |row| row.get(0))?;
            let busy_timeout: i64 = conn.query_row("PRAGMA busy_timeout", [], |row| row.get(0))?;
            Ok(SqlitePragmaStatus {
                journal_mode,
                synchronous,
                foreign_keys: foreign_keys != 0,
                busy_timeout,
            })
        })
    }

    pub fn applied_migrations(&self) -> Result<Vec<SchemaMigrationRecord>> {
        self.with_conn(|conn| {
            if !table_exists(conn, "schema_migrations")? {
                return Ok(Vec::new());
            }
            query_all(
                conn,
                "SELECT version, applied_at FROM schema_migrations ORDER BY version",
                [],
                |row| {
                    Ok(SchemaMigrationRecord {
                        version: row.get(0)?,
                        applied_at: timestamp(row, 1)?,
                    })
                },
            )
        })
    }

    pub fn schema_version(&self) -> Result<u32> {
        self.with_conn(schema_version_conn)
    }

    pub fn get_store_id(&self) -> Result<Option<String>> {
        self.with_conn(|conn| {
            let value: Option<String> = conn
                .query_row(
                    "SELECT value FROM store_meta WHERE key = 'store_id'",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            match value {
                Some(id) => {
                    validate_store_id(&id).map_err(|err| {
                        anyhow!("invalid database data: bad store_id in store_meta: {err}")
                    })?;
                    Ok(Some(id))
                }
                None => Ok(None),
            }
        })
    }

    pub fn set_store_id(&self, store_id: &str) -> Result<()> {
        validate_store_id(store_id)?;
        self.with_tx(|tx| {
            tx.execute(
                "INSERT OR REPLACE INTO store_meta (key, value) VALUES ('store_id', ?1)",
                params![store_id],
            )?;
            Ok(())
        })
    }

    pub fn ensure_blob(&self, hash: &BlobHash, size: u64) -> Result<bool> {
        let now = now_rfc3339();
        self.with_tx(|tx| ensure_blob_tx(tx, hash, size, &now))
    }

    pub fn mark_blob_verified(&self, hash: &BlobHash) -> Result<()> {
        let now = now_rfc3339();
        self.with_tx(|tx| {
            let changed = tx.execute(
                "UPDATE blobs SET verified_at = ?1 WHERE hash = ?2",
                params![now, hash.as_str()],
            )?;
            if changed == 0 {
                bail!("not found: blob {hash}");
            }
            Ok(())
        })
    }

    pub fn get_blob(&self, hash: &BlobHash) -> Result<Option<BlobRecord>> {
        self.with_conn(|conn| {
            query_opt(
                conn,
                "SELECT size,created_at,verified_at FROM blobs WHERE hash=?1",
                [hash.as_str()],
                |row| {
                    Ok(BlobRecord {
                        hash: hash.clone(),
                        size: size_from_i64(row.get(0)?)?,
                        created_at: timestamp(row, 1)?,
                        verified_at: timestamp(row, 2)?,
                    })
                },
            )
        })
    }
}

pub(crate) fn now_rfc3339() -> String {
    format_ts(Utc::now())
}

pub(crate) fn format_ts(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

pub(crate) fn parse_ts(raw: &str) -> Result<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(raw)
        .map(|parsed| parsed.with_timezone(&Utc))
        .map_err(|err| anyhow!("invalid database data: bad timestamp {raw:?}: {err}"))
}

/// 事务内登记 Blob 元数据：已存在时只核对字节大小一致，绝不顺手刷新 `verified_at` 假装重验过磁盘内容。
pub(crate) fn ensure_blob_tx(
    tx: &Transaction<'_>,
    hash: &BlobHash,
    size: u64,
    now: &str,
) -> Result<bool> {
    let existing: Option<i64> = tx
        .query_row(
            "SELECT size FROM blobs WHERE hash = ?1",
            params![hash.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(stored) = existing {
        let stored_size = size_from_i64(stored)?;
        if stored_size != size {
            bail!("invalid database data: blob {hash} size mismatch: {stored_size} vs {size}");
        }
        return Ok(false);
    }
    tx.execute(
        "INSERT INTO blobs (hash, size, created_at, verified_at, sync_seq) VALUES (?1, ?2, ?3, ?3, ?4)",
        params![hash.as_str(), size_to_i64(size)?, now, next_sync_seq_tx(tx)?],
    )?;
    Ok(true)
}

fn current_sync_seq_conn(conn: &Connection) -> Result<i64> {
    let value: String = conn.query_row(
        "SELECT COALESCE((SELECT value FROM store_meta WHERE key='sync_seq'), '0')",
        [],
        |r| r.get(0),
    )?;
    let seq = value.parse::<i64>()?;
    if seq < 0 {
        bail!("negative sync_seq");
    }
    Ok(seq)
}

fn next_sync_seq_tx(tx: &Transaction<'_>) -> Result<i64> {
    let seq = current_sync_seq_conn(tx)?
        .checked_add(1)
        .ok_or_else(|| anyhow!("sync_seq exhausted"))?;
    tx.execute(
        "INSERT INTO store_meta(key,value) VALUES ('sync_seq', ?1)
                ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        [seq.to_string()],
    )?;
    Ok(seq)
}

pub(crate) fn touch_entity_detached_tx(
    tx: &Transaction<'_>,
    entity_id: &str,
    now: &str,
) -> Result<()> {
    tx.execute(
        "UPDATE entities SET detached_at = ?1 WHERE id = ?2",
        params![now, entity_id],
    )?;
    Ok(())
}

fn timestamp(row: &rusqlite::Row<'_>, index: usize) -> Result<DateTime<Utc>> {
    parse_ts(row.get_ref(index)?.as_str()?)
}

fn decode_entity_row(row: &rusqlite::Row<'_>, offset: usize) -> Result<EntityRecord> {
    let kind = row.get_ref(offset + 1)?.as_str()?.parse()?;
    let blob: Option<String> = row.get(offset + 2)?;
    let meta_json: String = row.get(offset + 3)?;
    Ok(EntityRecord {
        id: row.get(offset)?,
        kind,
        blob_hash: blob.as_deref().map(BlobHash::parse).transpose()?,
        meta: EntityMeta::from_json_validated(&meta_json, kind)?,
        meta_json,
        created_at: timestamp(row, offset + 4)?,
        updated_at: timestamp(row, offset + 5)?,
    })
}

pub(crate) fn table_exists(conn: &Connection, table: &str) -> Result<bool> {
    let exists: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        params![table],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

pub(crate) fn schema_version_conn(conn: &Connection) -> Result<u32> {
    if !table_exists(conn, "schema_migrations")? {
        return Ok(0);
    }
    let version: i64 = conn.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
        [],
        |row| row.get(0),
    )?;
    u32::try_from(version)
        .map_err(|_| anyhow!("invalid database data: invalid schema version {version}"))
}

pub(crate) fn size_to_i64(size: u64) -> Result<i64> {
    i64::try_from(size).map_err(|_| anyhow!("invalid database data: size {size} out of range"))
}

pub(crate) fn size_from_i64(size: i64) -> Result<u64> {
    u64::try_from(size).map_err(|_| anyhow!("invalid database data: negative size {size}"))
}

pub(crate) fn parse_blob_hash_str(value: &str, field: &str) -> Result<BlobHash> {
    BlobHash::parse(value)
        .map_err(|_| anyhow!("invalid database data: bad blob hash in {field}: {value:?}"))
}

pub(crate) fn validate_meta_json(json: &str, kind: EntityKind) -> Result<(EntityMeta, String)> {
    let mut meta = EntityMeta::from_json_validated(json, kind)?;
    meta.mtime = format_ts(parse_ts(&meta.mtime)?);
    let canonical = meta.to_json()?;
    Ok((meta, canonical))
}

pub(crate) fn validate_kind_blob_rule(kind: EntityKind, blob: Option<&BlobHash>) -> Result<()> {
    if matches!(kind, EntityKind::Group | EntityKind::Symlink) && blob.is_some() {
        bail!("invalid database data: {kind} entity must not carry a blob_hash");
    }
    Ok(())
}

pub(crate) fn entity_exists_conn(conn: &Connection, id: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM entities WHERE id=?1")?
        .exists([id])?)
}

pub(crate) fn get_entity_conn(conn: &Connection, id: &str) -> Result<Option<EntityRecord>> {
    query_opt(
        conn,
        "SELECT id, kind, blob_hash, meta_json, created_at, updated_at FROM entities WHERE id = ?1",
        [id],
        |row| decode_entity_row(row, 0),
    )
}

fn query_opt<T>(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
    mapper: impl FnOnce(&rusqlite::Row<'_>) -> Result<T>,
) -> Result<Option<T>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let mut rows = stmt.query(params)?;
    rows.next()?.map(mapper).transpose()
}

fn query_all<T>(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
    mapper: impl FnMut(&rusqlite::Row<'_>) -> Result<T>,
) -> Result<Vec<T>> {
    let mut stmt = conn.prepare_cached(sql)?;
    let rows = stmt.query(params)?;
    rows.and_then(mapper).collect()
}

fn mark_entity_tx(tx: &Transaction<'_>, id: &str) -> Result<()> {
    let changed = tx.execute(
        "UPDATE entities SET sync_seq=?1 WHERE id=?2",
        params![next_sync_seq_tx(tx)?, id],
    )?;
    if changed != 1 {
        bail!("missing entity {id}");
    }
    Ok(())
}
