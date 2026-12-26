//! Authoritative SQLite schema DDL (migration version 1).

/// Current schema migration version.
pub const LATEST_SCHEMA_VERSION: u32 = 1;

/// Full idempotent schema DDL applied inside migration version 1.
///
/// All tables, indexes, FTS5 virtual table, and synchronization triggers are
/// created here. The DDL is plain SQLite with no async runtime involvement.
pub const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS blobs (
    hash TEXT PRIMARY KEY,
    size INTEGER NOT NULL CHECK(size >= 0),
    created_at TEXT NOT NULL,
    verified_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS entities (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK(kind IN ('file', 'group', 'symlink')),
    blob_hash TEXT REFERENCES blobs(hash),
    meta_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK (
        (kind = 'symlink' AND blob_hash IS NULL)
        OR (kind IN ('file', 'group'))
    )
);

CREATE TABLE IF NOT EXISTS entity_versions (
    entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    version INTEGER NOT NULL CHECK(version >= 1),
    blob_hash TEXT NOT NULL REFERENCES blobs(hash),
    created_at TEXT NOT NULL,
    PRIMARY KEY (entity_id, version)
);

CREATE TABLE IF NOT EXISTS entity_relations (
    parent_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    child_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    rel_name TEXT NOT NULL,
    PRIMARY KEY (parent_id, child_id)
);

CREATE TABLE IF NOT EXISTS trees (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    mode TEXT NOT NULL DEFAULT 'ro' CHECK(mode IN ('ro')),
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tree_entries (
    tree_id TEXT NOT NULL REFERENCES trees(id) ON DELETE CASCADE,
    virtual_path TEXT NOT NULL,
    entity_id TEXT REFERENCES entities(id),
    updated_at TEXT NOT NULL,
    PRIMARY KEY (tree_id, virtual_path)
);

CREATE TABLE IF NOT EXISTS ingest_clues (
    id TEXT PRIMARY KEY,
    entity_id TEXT NOT NULL REFERENCES entities(id) ON DELETE CASCADE,
    source_host TEXT NOT NULL,
    orig_path TEXT NOT NULL,
    mtime TEXT NOT NULL,
    ingested_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mirror_state (
    source_id TEXT NOT NULL,
    rel_path TEXT NOT NULL,
    size INTEGER NOT NULL CHECK(size >= 0),
    mtime TEXT NOT NULL,
    blob_hash TEXT NOT NULL REFERENCES blobs(hash) ON DELETE CASCADE,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source_id, rel_path)
);

CREATE TABLE IF NOT EXISTS ai_semantics (
    entity_id TEXT PRIMARY KEY REFERENCES entities(id) ON DELETE CASCADE,
    description TEXT,
    tags_json TEXT,
    status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN ('pending', 'done', 'ignored')),
    model TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ai_semantics_embeddings (
    entity_id TEXT PRIMARY KEY REFERENCES entities(id) ON DELETE CASCADE,
    model TEXT NOT NULL,
    dim INTEGER NOT NULL CHECK(dim > 0),
    embedding_f32 BLOB NOT NULL CHECK(length(embedding_f32) = dim * 4),
    updated_at TEXT NOT NULL
);

CREATE VIRTUAL TABLE IF NOT EXISTS ai_semantics_fts USING fts5(
    entity_id UNINDEXED,
    description,
    tags_json
);

CREATE TRIGGER IF NOT EXISTS ai_semantics_fts_ai
AFTER INSERT ON ai_semantics
BEGIN
    INSERT INTO ai_semantics_fts(rowid, entity_id, description, tags_json)
    VALUES (
        new.rowid,
        new.entity_id,
        COALESCE(new.description, ''),
        COALESCE(new.tags_json, '')
    );
END;

CREATE TRIGGER IF NOT EXISTS ai_semantics_fts_ad
AFTER DELETE ON ai_semantics
BEGIN
    DELETE FROM ai_semantics_fts WHERE rowid = old.rowid;
END;

CREATE TRIGGER IF NOT EXISTS ai_semantics_fts_au
AFTER UPDATE ON ai_semantics
BEGIN
    DELETE FROM ai_semantics_fts WHERE rowid = old.rowid;
    INSERT INTO ai_semantics_fts(rowid, entity_id, description, tags_json)
    VALUES (
        new.rowid,
        new.entity_id,
        COALESCE(new.description, ''),
        COALESCE(new.tags_json, '')
    );
END;

CREATE INDEX IF NOT EXISTS idx_entities_blob_hash
    ON entities (blob_hash);

CREATE INDEX IF NOT EXISTS idx_entity_versions_blob_hash
    ON entity_versions (blob_hash);

CREATE INDEX IF NOT EXISTS idx_tree_entries_entity_id
    ON tree_entries (entity_id);

CREATE INDEX IF NOT EXISTS idx_entity_relations_child_id
    ON entity_relations (child_id);

CREATE INDEX IF NOT EXISTS idx_ingest_clues_entity_id
    ON ingest_clues (entity_id);

CREATE INDEX IF NOT EXISTS idx_ai_semantics_status
    ON ai_semantics (status);
"#;
