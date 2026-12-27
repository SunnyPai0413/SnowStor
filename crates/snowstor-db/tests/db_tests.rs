//! Integration tests for the single authoritative SnowStor SQLite database.

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::Path;

use chrono::{DateTime, Duration, SecondsFormat, TimeZone, Utc};
use snowstor_core::{BlobHash, EntityKind};
use snowstor_db::{
    cosine_similarity, decode_embedding_f32_le, default_orphan_grace, encode_embedding_f32_le,
    normalize_embedding_f32, validate_sqlite_vec_extension_path, AiSemanticInput, AiSemanticStatus,
    DbError, IngestBatchItem, IngestClueInput, MetaDb, MirrorStateInput, NewEntityInput,
    VecBackend, VEC0_DIMENSION,
};

fn blob(content: &str) -> BlobHash {
    BlobHash::sha256_from_bytes(content.as_bytes())
}

fn test_vec(dim: usize, seed: f32) -> Vec<f32> {
    let mut values = vec![0.0f32; dim];
    values[0] = seed;
    if dim > 1 {
        values[1] = 1.0;
    }
    values
}

fn l2_norm(values: &[f32]) -> f64 {
    values
        .iter()
        .map(|value| f64::from(*value) * f64::from(*value))
        .sum::<f64>()
        .sqrt()
}

fn squared_euclidean(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b.iter())
        .map(|(left, right)| {
            let diff = f64::from(*left) - f64::from(*right);
            diff * diff
        })
        .sum()
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 26, 12, 0, 0).unwrap()
}

fn utc_nanos(value: DateTime<Utc>) -> String {
    value.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn file_meta(mtime: DateTime<Utc>) -> String {
    serde_json::json!({
        "mtime": mtime.to_rfc3339(),
        "mode": 0o644,
        "uid": 1000,
        "gid": 1000,
    })
    .to_string()
}

fn symlink_meta(mtime: DateTime<Utc>, target: &str) -> String {
    serde_json::json!({
        "mtime": mtime.to_rfc3339(),
        "mode": 0o777,
        "symlink_target": target,
    })
    .to_string()
}

fn assert_utc_nanos_text(value: &str) {
    assert!(value.ends_with('Z'), "timestamp must be UTC Z: {value}");
    let (_, fractional) = value
        .split_once('.')
        .unwrap_or_else(|| panic!("timestamp must have fractional seconds: {value}"));
    let fractional = fractional.trim_end_matches('Z');
    assert_eq!(
        fractional.len(),
        9,
        "timestamp must keep nanosecond precision: {value}"
    );
    assert!(
        DateTime::parse_from_rfc3339(value).is_ok(),
        "timestamp must parse as RFC 3339: {value}"
    );
}

#[test]
fn connection_pragmas_wal_full_foreign_keys_and_busy_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("nested").join("database.sqlite");
    let db = MetaDb::open(&db_path).unwrap();
    assert!(db_path.exists(), "database file should be created");

    let status = db.pragma_status().unwrap();
    assert_eq!(status.journal_mode, "wal");
    assert_eq!(status.synchronous, 2, "synchronous must be FULL (2)");
    assert!(status.foreign_keys, "foreign_keys must be ON");
    assert_eq!(status.busy_timeout, 5000);
    assert_eq!(db.schema_version().unwrap(), 1);
    assert_eq!(db.vec_backend(), VecBackend::ExactCosine);

    // Cloned handles share the same database and report the same pragmas.
    let cloned = db.clone();
    assert_eq!(cloned.pragma_status().unwrap(), status);

    // Reopening an existing database is idempotent and preserves WAL/FULL.
    drop(db);
    let reopened = MetaDb::open(&db_path).unwrap();
    let reopened_status = reopened.pragma_status().unwrap();
    assert_eq!(reopened_status.journal_mode, "wal");
    assert_eq!(reopened_status.synchronous, 2);
    assert!(reopened_status.foreign_keys);
    assert_eq!(reopened_status.busy_timeout, 5000);

    // In-memory databases keep the same synchronous/FK/busy-timeout/schema
    // behavior; SQLite reports journal_mode "memory" for them.
    let in_memory = MetaDb::open_in_memory().unwrap();
    let memory_status = in_memory.pragma_status().unwrap();
    assert_eq!(memory_status.journal_mode, "memory");
    assert_eq!(memory_status.synchronous, 2);
    assert!(memory_status.foreign_keys);
    assert_eq!(memory_status.busy_timeout, 5000);
    assert_eq!(in_memory.schema_version().unwrap(), 1);
}

#[test]
fn migrations_are_idempotent_versioned_and_recorded() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("migrate.sqlite");
    let db = MetaDb::open_unmigrated(&db_path).unwrap();
    assert_eq!(db.schema_version().unwrap(), 0);
    assert!(db.list_migrations().unwrap().is_empty());

    let tables_before = db
        .with_raw_connection(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'entities'",
                [],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(tables_before, 0);

    assert_eq!(db.migrate().unwrap(), 1);
    assert_eq!(db.schema_version().unwrap(), 1);
    let first_history = db.list_migrations().unwrap();
    assert_eq!(first_history.len(), 1);
    assert_eq!(first_history[0].version, 1);
    let first_applied_at = first_history[0].applied_at;

    let stored_applied_at: String = db
        .with_raw_connection(|conn| {
            conn.query_row(
                "SELECT applied_at FROM schema_migrations WHERE version = 1",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_utc_nanos_text(&stored_applied_at);

    // Re-running migrate does not duplicate version 1 or change applied_at.
    assert_eq!(db.migrate().unwrap(), 1);
    let second_history = db.list_migrations().unwrap();
    assert_eq!(second_history.len(), 1);
    assert_eq!(second_history[0].applied_at, first_applied_at);

    // Reopening an already-migrated file keeps the original applied_at.
    drop(db);
    let reopened = MetaDb::open(&db_path).unwrap();
    assert_eq!(reopened.schema_version().unwrap(), 1);
    let reopened_history = reopened.list_migrations().unwrap();
    assert_eq!(reopened_history.len(), 1);
    assert_eq!(reopened_history[0].applied_at, first_applied_at);

    // In-memory handles behave the same for unmigrated/migrated/idempotent.
    let memory = MetaDb::open_in_memory_unmigrated().unwrap();
    assert_eq!(memory.schema_version().unwrap(), 0);
    assert!(memory.list_migrations().unwrap().is_empty());
    assert_eq!(memory.migrate().unwrap(), 1);
    assert_eq!(memory.schema_version().unwrap(), 1);
    assert_eq!(memory.migrate().unwrap(), 1);
    assert_eq!(memory.list_migrations().unwrap().len(), 1);
}

#[test]
fn schema_tables_and_constraints_are_enforced() {
    let db = MetaDb::open_in_memory().unwrap();
    let expected_tables = [
        "schema_migrations",
        "blobs",
        "entities",
        "entity_versions",
        "entity_relations",
        "trees",
        "tree_entries",
        "ingest_clues",
        "mirror_state",
        "ai_semantics",
        "ai_semantics_fts",
        "ai_semantics_embeddings",
    ];
    db.with_raw_connection(|conn| {
        for table in expected_tables {
            let exists: i64 = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
                [table],
                |row| row.get(0),
            )?;
            assert_eq!(exists, 1, "missing required table {table}");
        }
        let mut statement = conn.prepare("PRAGMA table_info(trees)")?;
        let columns = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(5)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let names: Vec<&str> = columns.iter().map(|(name, _, _)| name.as_str()).collect();
        assert_eq!(names, vec!["id", "name", "created_at"]);
        let id_column = columns.iter().find(|(name, _, _)| name == "id").unwrap();
        assert_eq!(id_column.1.to_ascii_uppercase(), "INTEGER");
        assert_eq!(id_column.2, 1, "trees.id must be the INTEGER primary key");
        assert!(
            !columns.iter().any(|(name, _, _)| name == "mode"),
            "trees must not have a mode column"
        );
        Ok(())
    })
    .unwrap();

    let at = base_time();
    let ts = utc_nanos(at);
    let hash = blob("constraint-blob");
    let meta_file = file_meta(at);
    let meta_symlink = symlink_meta(at, "target-file");

    db.with_raw_connection(|conn| {
        // Seed one valid row per table.
        conn.execute(
            "INSERT INTO blobs (hash, size, created_at, verified_at) VALUES (?1, 5, ?2, ?2)",
            rusqlite::params![hash.as_str(), ts],
        )?;
        conn.execute(
            "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at)
             VALUES ('e-file', 'file', ?1, ?2, ?3, ?3)",
            rusqlite::params![hash.as_str(), meta_file, ts],
        )?;
        conn.execute(
            "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at)
             VALUES ('e-group', 'group', NULL, ?1, ?2, ?2)",
            rusqlite::params![meta_file, ts],
        )?;
        conn.execute(
            "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at)
             VALUES ('e-sym', 'symlink', NULL, ?1, ?2, ?2)",
            rusqlite::params![meta_symlink, ts],
        )?;
        conn.execute(
            "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
             VALUES ('e-file', 1, ?1, ?2)",
            rusqlite::params![hash.as_str(), ts],
        )?;
        conn.execute(
            "INSERT INTO entity_relations (parent_id, child_id, rel_name)
             VALUES ('e-group', 'e-file', 'contains')",
            [],
        )?;
        conn.execute(
            "INSERT INTO trees (name, created_at) VALUES ('ok-tree', ?1)",
            rusqlite::params![ts],
        )?;
        let ok_tree_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at)
             VALUES (?1, 'ok/file', 'e-file', ?2)",
            rusqlite::params![ok_tree_id, ts],
        )?;
        conn.execute(
            "INSERT INTO ingest_clues (id, entity_id, source_host, orig_path, mtime, ingested_at)
             VALUES ('clue-1', 'e-file', 'local', '/orig/file', ?1, ?1)",
            rusqlite::params![ts],
        )?;
        conn.execute(
            "INSERT INTO mirror_state (source_id, rel_path, size, mtime, blob_hash, updated_at)
             VALUES ('src', 'rel/file', 5, ?1, ?2, ?1)",
            rusqlite::params![ts, hash.as_str()],
        )?;
        conn.execute(
            "INSERT INTO ai_semantics
                 (entity_id, description, tags_json, status, model, updated_at)
             VALUES ('e-file', 'description', '[\"tag\"]', 'pending', 'model', ?1)",
            rusqlite::params![ts],
        )?;
        conn.execute(
            "INSERT INTO ai_semantics_embeddings
                 (entity_id, model, dim, embedding_f32, updated_at)
             VALUES ('e-file', 'model', 2, ?1, ?2)",
            rusqlite::params![vec![0u8; 8], ts],
        )?;

        // blobs: primary key + non-negative size check.
        assert!(conn
            .execute(
                "INSERT INTO blobs (hash, size, created_at, verified_at) VALUES (?1, 5, ?2, ?2)",
                rusqlite::params![hash.as_str(), ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO blobs (hash, size, created_at, verified_at)
                 VALUES ('sha256-ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff', -1, ?1, ?1)",
                rusqlite::params![ts],
            )
            .is_err());

        // entities: kind CHECK, FK to blobs, symlink blob_hash CHECK.
        assert!(conn
            .execute(
                "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at)
                 VALUES ('bad-kind', 'directory', NULL, ?1, ?2, ?2)",
                rusqlite::params![meta_file, ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at)
                 VALUES ('missing-blob', 'file', 'sha256-0000000000000000000000000000000000000000000000000000000000000000', ?1, ?2, ?2)",
                rusqlite::params![meta_file, ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO entities (id, kind, blob_hash, meta_json, created_at, updated_at)
                 VALUES ('sym-with-blob', 'symlink', ?1, ?2, ?3, ?3)",
                rusqlite::params![hash.as_str(), meta_symlink, ts],
            )
            .is_err());

        // entity_versions: PK, FKs, version >= 1 check.
        assert!(conn
            .execute(
                "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
                 VALUES ('e-file', 1, ?1, ?2)",
                rusqlite::params![hash.as_str(), ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
                 VALUES ('e-file', 0, ?1, ?2)",
                rusqlite::params![hash.as_str(), ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
                 VALUES ('missing-entity', 1, ?1, ?2)",
                rusqlite::params![hash.as_str(), ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO entity_versions (entity_id, version, blob_hash, created_at)
                 VALUES ('e-file', 2, 'sha256-0000000000000000000000000000000000000000000000000000000000000000', ?1)",
                rusqlite::params![ts],
            )
            .is_err());

        // entity_relations: PK and FKs.
        assert!(conn
            .execute(
                "INSERT INTO entity_relations (parent_id, child_id, rel_name)
                 VALUES ('e-group', 'e-file', 'duplicate-pk')",
                [],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO entity_relations (parent_id, child_id, rel_name)
                 VALUES ('e-file', 'missing-entity', 'missing-child')",
                [],
            )
            .is_err());

        // trees: AUTOINCREMENT integer id, unique name, created_at not null.
        assert!(conn
            .execute(
                "INSERT INTO trees (name, created_at) VALUES ('ok-tree', ?1)",
                rusqlite::params![ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO trees (name, created_at) VALUES ('missing-created-at', NULL)",
                [],
            )
            .is_err());

        // tree_entries: PK, integer tree FK, entity FK, NULL entity allowed.
        assert!(conn
            .execute(
                "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at)
                 VALUES (?1, 'ok/file', 'e-file', ?2)",
                rusqlite::params![ok_tree_id, ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at)
                 VALUES (999999, 'x', NULL, ?1)",
                rusqlite::params![ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at)
                 VALUES (?1, 'bad-entity', 'missing-entity', ?2)",
                rusqlite::params![ok_tree_id, ts],
            )
            .is_err());
        conn.execute(
            "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at)
             VALUES (?1, 'empty', NULL, ?2)",
            rusqlite::params![ok_tree_id, ts],
        )?;

        // ingest_clues: PK and entity FK.
        assert!(conn
            .execute(
                "INSERT INTO ingest_clues (id, entity_id, source_host, orig_path, mtime, ingested_at)
                 VALUES ('clue-1', 'e-file', 'local', '/dup', ?1, ?1)",
                rusqlite::params![ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO ingest_clues (id, entity_id, source_host, orig_path, mtime, ingested_at)
                 VALUES ('clue-2', 'missing-entity', 'local', '/x', ?1, ?1)",
                rusqlite::params![ts],
            )
            .is_err());

        // mirror_state: PK and blob FK.
        assert!(conn
            .execute(
                "INSERT INTO mirror_state (source_id, rel_path, size, mtime, blob_hash, updated_at)
                 VALUES ('src', 'rel/file', 5, ?1, ?2, ?1)",
                rusqlite::params![ts, hash.as_str()],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO mirror_state (source_id, rel_path, size, mtime, blob_hash, updated_at)
                 VALUES ('src', 'rel/missing', 5, ?1, 'sha256-0000000000000000000000000000000000000000000000000000000000000000', ?1)",
                rusqlite::params![ts],
            )
            .is_err());

        // ai_semantics: status CHECK, entity FK.
        assert!(conn
            .execute(
                "INSERT INTO ai_semantics (entity_id, description, tags_json, status, model, updated_at)
                 VALUES ('e-sym', 'd', NULL, 'bogus', NULL, ?1)",
                rusqlite::params![ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO ai_semantics (entity_id, description, tags_json, status, model, updated_at)
                 VALUES ('missing-entity', 'd', NULL, 'pending', NULL, ?1)",
                rusqlite::params![ts],
            )
            .is_err());

        // ai_semantics_embeddings: dim > 0 CHECK, blob length CHECK, entity FK.
        assert!(conn
            .execute(
                "INSERT INTO ai_semantics_embeddings (entity_id, model, dim, embedding_f32, updated_at)
                 VALUES ('e-sym', 'model', 0, ?1, ?2)",
                rusqlite::params![vec![0u8; 0], ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO ai_semantics_embeddings (entity_id, model, dim, embedding_f32, updated_at)
                 VALUES ('e-sym', 'model', 2, ?1, ?2)",
                rusqlite::params![vec![0u8; 4], ts],
            )
            .is_err());
        assert!(conn
            .execute(
                "INSERT INTO ai_semantics_embeddings (entity_id, model, dim, embedding_f32, updated_at)
                 VALUES ('missing-entity', 'model', 2, ?1, ?2)",
                rusqlite::params![vec![0u8; 8], ts],
            )
            .is_err());
        Ok(())
    })
    .unwrap();

    // The schema constraints and triggers are all present in a migrated file.
    drop(db);
    let in_memory = MetaDb::open_in_memory().unwrap();
    assert_eq!(in_memory.schema_version().unwrap(), 1);
}

#[test]
fn meta_json_validation_symlink_rules_and_normalization() {
    let db = MetaDb::open_in_memory().unwrap();
    let at = base_time();
    let hash = blob("meta-content");
    db.record_blob_at(&hash, 12, at).unwrap();

    // Offset timestamp is normalized to UTC with nanosecond precision.
    let raw_meta =
        r#"{"mtime":"2026-12-26T20:00:00.123456789+08:00","mode":420,"uid":1000,"gid":2000}"#;
    let file = db
        .create_entity_at(
            NewEntityInput::new(EntityKind::File, raw_meta).with_blob_hash(hash.clone()),
            at,
        )
        .unwrap();
    assert_eq!(file.kind, EntityKind::File);
    assert_eq!(file.meta.mode, 420);
    assert_eq!(file.meta.uid, Some(1000));
    assert_eq!(file.meta.gid, Some(2000));
    assert_eq!(file.meta.mtime, "2026-12-26T12:00:00.123456789Z");
    assert!(file
        .meta_json
        .contains("\"mtime\":\"2026-12-26T12:00:00.123456789Z\""));
    assert_eq!(file.blob_hash, Some(hash.clone()));
    assert_eq!(db.list_entity_versions(&file.id).unwrap().len(), 1);

    // Forbidden / unknown fields are rejected through EntityMeta validation.
    for forbidden in ["xattr", "acl", "hardlink", "hardlinks", "unknown_field"] {
        let bad = format!(r#"{{"mtime":"2026-12-26T00:00:00Z","mode":420,"{forbidden}":{{}}}}"#);
        let error = db
            .create_entity(NewEntityInput::new(EntityKind::File, bad).with_blob_hash(hash.clone()))
            .unwrap_err();
        assert!(
            matches!(error, DbError::Core(_)),
            "forbidden field {forbidden} returned {error:?}"
        );
    }

    // Out-of-range mode and malformed mtime are rejected.
    for bad in [
        r#"{"mtime":"2026-12-26T00:00:00Z","mode":65536}"#,
        r#"{"mtime":"not-a-timestamp","mode":420}"#,
        r#"{"mode":420}"#,
        r#"{"mtime":"2026-12-26T00:00:00Z"}"#,
    ] {
        assert!(db
            .create_entity(NewEntityInput::new(EntityKind::File, bad).with_blob_hash(hash.clone()))
            .is_err());
    }

    // Symlink requires and only allows a non-empty, NUL-free symlink_target.
    let valid_symlink = symlink_meta(at, "../target/file.txt");
    let symlink = db
        .create_entity_at(
            NewEntityInput::new(EntityKind::Symlink, valid_symlink.clone()),
            at,
        )
        .unwrap();
    assert_eq!(symlink.kind, EntityKind::Symlink);
    assert!(symlink.blob_hash.is_none());
    assert_eq!(
        symlink.meta.symlink_target.as_deref(),
        Some("../target/file.txt")
    );

    // Symlink carrying a blob_hash is rejected.
    let error = db
        .create_entity(
            NewEntityInput::new(EntityKind::Symlink, valid_symlink.clone())
                .with_blob_hash(hash.clone()),
        )
        .unwrap_err();
    assert!(matches!(error, DbError::InvalidData(_)));

    // Missing/empty/NUL targets are rejected.
    for bad_target in [None, Some(""), Some("bad\0target")] {
        let meta = match bad_target {
            None => serde_json::json!({"mtime": at.to_rfc3339(), "mode": 0o777}).to_string(),
            Some(target) => symlink_meta(at, target),
        };
        assert!(db
            .create_entity(NewEntityInput::new(EntityKind::Symlink, meta))
            .is_err());
    }

    // Non-symlink entities must not carry symlink_target.
    for kind in [EntityKind::File, EntityKind::Group] {
        let bad = serde_json::json!({
            "mtime": at.to_rfc3339(),
            "mode": 0o644,
            "symlink_target": "nope",
        })
        .to_string();
        let mut input = NewEntityInput::new(kind, bad);
        if kind == EntityKind::File {
            input = input.with_blob_hash(hash.clone());
        }
        assert!(db.create_entity(input).is_err());
    }

    // Reading back validates stored metadata too.
    let stored = db.get_entity(&symlink.id).unwrap().unwrap();
    assert_eq!(
        stored.meta.symlink_target.as_deref(),
        Some("../target/file.txt")
    );
    assert!(db
        .update_entity_meta(
            &file.id,
            r#"{"mtime":"2026-12-26T00:00:00Z","mode":420,"acl":[]}"#
        )
        .is_err());
}

#[test]
fn trees_are_read_only_support_null_empty_dirs_and_no_inbox() {
    let db = MetaDb::open_in_memory().unwrap();
    let at = base_time();
    let tree = db.create_tree_at("photos", at).unwrap();
    assert_eq!(tree.name, "photos");
    assert_eq!(
        tree.id, 1,
        "create_tree returns an auto-incrementing integer id"
    );
    assert_eq!(tree.created_at, at);
    assert_eq!(db.get_tree_by_id(tree.id).unwrap(), Some(tree.clone()));
    assert!(db.get_tree_by_id(i64::MAX).unwrap().is_none());
    let second_tree = db.create_tree_at("v1", at).unwrap();
    assert_eq!(second_tree.id, 2, "tree ids increment as integers");

    // A freshly created tree has no entries and no pre-created /inbox.
    assert!(db.list_tree_entries("photos").unwrap().is_empty());
    assert!(db.get_tree_entry("photos", "inbox").unwrap().is_none());

    // Duplicate and invalid tree names are rejected.
    assert!(db.create_tree("photos").is_err());
    for bad_name in ["", "Bad", "bad/name", "../x", "-leading"] {
        assert!(db.create_tree(bad_name).is_err());
    }

    // ensure_tree is idempotent.
    let ensured = db.ensure_tree("photos").unwrap();
    assert_eq!(ensured.id, tree.id);

    // NULL entity_id expresses an empty directory.
    let empty = db
        .set_tree_entry_at("photos", "empty/dir", None, at)
        .unwrap();
    assert!(empty.entity_id.is_none());
    assert_eq!(empty.virtual_path, "empty/dir");
    let fetched = db.get_tree_entry("photos", "empty/dir").unwrap().unwrap();
    assert!(fetched.entity_id.is_none());

    // Path traversal and malformed virtual paths are rejected.
    for bad_path in [
        "", "/abs", "a/", "a//b", ".", "..", "../a", "a/../b", "a\\b", "a\0b",
    ] {
        assert!(
            db.set_tree_entry("photos", bad_path, None).is_err(),
            "expected invalid virtual path {bad_path:?}"
        );
    }
    assert!(db.set_tree_entry("missing-tree", "x", None).is_err());

    // Attach a file entity and exercise prefix listing.
    let hash = blob("tree-file");
    db.record_blob_at(&hash, 9, at).unwrap();
    let entity = db
        .create_entity_at(
            NewEntityInput::new(EntityKind::File, file_meta(at)).with_blob_hash(hash),
            at,
        )
        .unwrap();
    let entry = db
        .set_tree_entry_at("photos", "dir/file.txt", Some(&entity.id), at)
        .unwrap();
    assert_eq!(entry.tree_id, tree.id);
    assert_eq!(entry.entity_id.as_deref(), Some(entity.id.as_str()));

    let all = db.list_tree_entries("photos").unwrap();
    assert_eq!(all.len(), 2);
    let dir_entries = db
        .list_tree_entries_with_prefix("photos", Some("dir"))
        .unwrap();
    assert_eq!(dir_entries.len(), 1);
    assert_eq!(dir_entries[0].virtual_path, "dir/file.txt");
    let empty_entries = db
        .list_tree_entries_with_prefix("photos", Some("empty"))
        .unwrap();
    assert_eq!(empty_entries.len(), 1);
    assert_eq!(empty_entries[0].virtual_path, "empty/dir");
    assert_eq!(
        db.list_tree_entries_with_prefix("photos", None)
            .unwrap()
            .len(),
        2
    );

    // Overwriting an entry with NULL converts it to an empty directory.
    let overwritten = db
        .set_tree_entry_at("photos", "dir/file.txt", None, at)
        .unwrap();
    assert!(overwritten.entity_id.is_none());
    assert_eq!(db.list_tree_entries("photos").unwrap().len(), 2);

    // Removing entries does not delete entities.
    assert!(db.remove_tree_entry("photos", "empty/dir").unwrap());
    assert!(db.get_tree_entry("photos", "empty/dir").unwrap().is_none());
    assert!(!db.remove_tree_entry("photos", "empty/dir").unwrap());
    assert!(db.get_entity(&entity.id).unwrap().is_some());

    let trees = db.list_trees().unwrap();
    assert_eq!(trees.len(), 2);
    let photos = trees.iter().find(|tree| tree.name == "photos").unwrap();
    assert_eq!(photos.id, tree.id);
    assert!(db.list_tree_entries("missing-tree").is_err());
    assert!(db.get_tree_entry("missing-tree", "x").unwrap().is_none());
}

#[test]
fn batch_ingest_reuses_file_entities_and_appends_versions() {
    let db = MetaDb::open_in_memory().unwrap();
    let t0 = base_time();
    let t1 = t0 + Duration::seconds(1);
    let t2 = t0 + Duration::seconds(2);
    db.create_tree_at("drop", t0).unwrap();

    let hash1 = blob("version-one");
    let hash2 = blob("version-two");
    let item1 = IngestBatchItem {
        tree_name: "drop".to_string(),
        virtual_path: "docs/report.txt".to_string(),
        kind: EntityKind::File,
        blob_hash: Some(hash1.clone()),
        blob_size: Some(11),
        meta_json: file_meta(t1),
        source_id: Some("src-drop".to_string()),
        rel_path: Some("report.txt".to_string()),
        clue: Some(IngestClueInput {
            source_host: "host-a".to_string(),
            orig_path: "/drop/report.txt".to_string(),
            mtime: t1,
        }),
    };

    let result1 = db
        .ingest_batch_at(std::slice::from_ref(&item1), t1)
        .unwrap();
    assert_eq!(result1.items.len(), 1);
    let first = &result1.items[0];
    assert!(first.entity_created);
    assert_eq!(first.version, Some(1));
    assert!(first.blob_created);
    assert!(first.mirror_updated);
    assert!(first.clue_id.is_some());
    assert_eq!(result1.blobs_created, 1);
    assert_eq!(result1.blobs_existing, 0);
    assert_eq!(result1.entities_created, 1);
    assert_eq!(result1.entities_updated, 0);
    assert_eq!(result1.versions_appended, 1);
    assert_eq!(result1.clues_recorded, 1);
    assert_eq!(result1.mirror_states_updated, 1);
    let entity_id = first.entity_id.clone();

    let entity1 = db.get_entity(&entity_id).unwrap().unwrap();
    assert_eq!(entity1.kind, EntityKind::File);
    assert_eq!(entity1.blob_hash, Some(hash1.clone()));
    assert_eq!(entity1.meta.mtime, utc_nanos(t1));
    assert_eq!(entity1.created_at, t1);
    assert_eq!(entity1.updated_at, t1);

    let versions1 = db.list_entity_versions(&entity_id).unwrap();
    assert_eq!(versions1.len(), 1);
    assert_eq!(versions1[0].version, 1);
    assert_eq!(versions1[0].blob_hash, hash1);
    assert_eq!(versions1[0].created_at, t1);

    let entry1 = db
        .get_tree_entry("drop", "docs/report.txt")
        .unwrap()
        .unwrap();
    assert_eq!(entry1.entity_id.as_deref(), Some(entity_id.as_str()));
    assert_eq!(entry1.updated_at, t1);

    let mirror1 = db
        .get_mirror_state("src-drop", "report.txt")
        .unwrap()
        .unwrap();
    assert_eq!(mirror1.size, 11);
    assert_eq!(mirror1.mtime, t1);
    assert_eq!(mirror1.blob_hash, hash1);
    assert_eq!(mirror1.updated_at, t1);
    assert!(db
        .is_mirror_unchanged("src-drop", "report.txt", 11, t1)
        .unwrap());
    assert!(!db
        .is_mirror_unchanged("src-drop", "report.txt", 11, t1 + Duration::seconds(1))
        .unwrap());

    let clues1 = db.list_ingest_clues_for_entity(&entity_id).unwrap();
    assert_eq!(clues1.len(), 1);
    assert_eq!(clues1[0].id, first.clue_id.clone().unwrap());
    assert_eq!(clues1[0].source_host, "host-a");
    assert_eq!(clues1[0].orig_path, "/drop/report.txt");
    assert_eq!(clues1[0].mtime, t1);
    assert_eq!(clues1[0].ingested_at, t1);
    assert_eq!(
        db.get_ingest_clue(&clues1[0].id).unwrap().unwrap(),
        clues1[0]
    );

    // Same virtual path + file entity is reused, version increments, and all
    // linked state is updated in the same transaction.
    let mut item2 = item1.clone();
    item2.blob_hash = Some(hash2.clone());
    item2.blob_size = Some(11);
    item2.meta_json = file_meta(t2);
    item2.clue = Some(IngestClueInput {
        source_host: "host-a".to_string(),
        orig_path: "/drop/report-v2.txt".to_string(),
        mtime: t2,
    });
    let result2 = db.ingest_batch_at(&[item2.clone(), item2], t2).unwrap();
    // Both items in the same batch point at the same path; item 1 updates the
    // reused entity to version 2 and item 2 updates it again to version 3.
    assert_eq!(result2.items.len(), 2);
    let second = &result2.items[0];
    assert_eq!(second.entity_id, entity_id);
    assert!(!second.entity_created);
    assert_eq!(second.version, Some(2));
    assert!(second.blob_created);
    assert!(second.mirror_updated);
    assert!(second.clue_id.is_some());
    assert!(!result2.items[1].blob_created);
    assert_eq!(result2.entities_created, 0);
    assert_eq!(result2.entities_updated, 2);
    assert_eq!(result2.versions_appended, 2);
    assert_eq!(result2.blobs_created, 1);
    assert_eq!(result2.blobs_existing, 1);

    let entity2 = db.get_entity(&entity_id).unwrap().unwrap();
    assert_eq!(entity2.blob_hash, Some(hash2.clone()));
    assert_eq!(entity2.meta.mtime, utc_nanos(t2));
    assert_eq!(entity2.updated_at, t2);
    let versions2 = db.list_entity_versions(&entity_id).unwrap();
    assert_eq!(
        versions2
            .iter()
            .map(|version| version.version)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(versions2[0].blob_hash, hash1);
    assert_eq!(versions2[1].blob_hash, hash2);
    assert_eq!(versions2[2].blob_hash, hash2);
    assert_eq!(
        db.list_ingest_clues_for_entity(&entity_id).unwrap().len(),
        3
    );
    let mirror2 = db
        .get_mirror_state("src-drop", "report.txt")
        .unwrap()
        .unwrap();
    assert_eq!(mirror2.blob_hash, hash2);
    assert_eq!(mirror2.mtime, t2);
    assert_eq!(mirror2.updated_at, t2);

    // Historical and current blob hashes are both GC-active.
    let active = db.active_blob_hashes().unwrap();
    assert!(active.contains(&hash1));
    assert!(active.contains(&hash2));

    // A new path creates a new entity while reusing the existing blob row.
    let item3 = IngestBatchItem {
        tree_name: "drop".to_string(),
        virtual_path: "docs/copy.txt".to_string(),
        kind: EntityKind::File,
        blob_hash: Some(hash2.clone()),
        blob_size: Some(11),
        meta_json: file_meta(t2),
        source_id: None,
        rel_path: None,
        clue: None,
    };
    let result3 = db.ingest_batch_at(&[item3], t2).unwrap();
    let third = &result3.items[0];
    assert!(third.entity_created);
    assert_eq!(third.version, Some(1));
    assert!(!third.blob_created);
    assert!(!third.mirror_updated);
    assert!(third.clue_id.is_none());
    assert_ne!(third.entity_id, entity_id);
    assert_eq!(result3.blobs_created, 0);
    assert_eq!(result3.blobs_existing, 1);
    assert_eq!(result3.entities_created, 1);
    assert_eq!(result3.versions_appended, 1);

    // Symlink batch items reuse same-kind entities without versions/blobs.
    let symlink_item = IngestBatchItem {
        tree_name: "drop".to_string(),
        virtual_path: "links/latest".to_string(),
        kind: EntityKind::Symlink,
        blob_hash: None,
        blob_size: None,
        meta_json: symlink_meta(t1, "report.txt"),
        source_id: None,
        rel_path: None,
        clue: None,
    };
    let symlink_result = db
        .ingest_batch_at(std::slice::from_ref(&symlink_item), t1)
        .unwrap();
    let sym_outcome = &symlink_result.items[0];
    assert!(sym_outcome.entity_created);
    assert_eq!(sym_outcome.version, None);
    assert!(!sym_outcome.blob_created);
    let sym_entity_id = sym_outcome.entity_id.clone();
    let sym_entity = db.get_entity(&sym_entity_id).unwrap().unwrap();
    assert_eq!(sym_entity.kind, EntityKind::Symlink);
    assert!(sym_entity.blob_hash.is_none());
    assert_eq!(
        sym_entity.meta.symlink_target.as_deref(),
        Some("report.txt")
    );
    assert!(db.list_entity_versions(&sym_entity_id).unwrap().is_empty());

    let mut symlink_update = symlink_item;
    symlink_update.meta_json = symlink_meta(t2, "report-v2.txt");
    let sym_result2 = db.ingest_batch_at(&[symlink_update], t2).unwrap();
    assert_eq!(sym_result2.items[0].entity_id, sym_entity_id);
    assert!(!sym_result2.items[0].entity_created);
    assert_eq!(sym_result2.items[0].version, None);
    assert_eq!(
        db.get_entity(&sym_entity_id)
            .unwrap()
            .unwrap()
            .meta
            .symlink_target
            .as_deref(),
        Some("report-v2.txt")
    );

    // A symlink replacing a file path creates a new symlink entity because no
    // existing symlink entity exists at that virtual path.
    let replace_file_with_link = IngestBatchItem {
        tree_name: "drop".to_string(),
        virtual_path: "docs/report.txt".to_string(),
        kind: EntityKind::Symlink,
        blob_hash: None,
        blob_size: None,
        meta_json: symlink_meta(t2, "elsewhere"),
        source_id: None,
        rel_path: None,
        clue: None,
    };
    let replaced = db.ingest_batch_at(&[replace_file_with_link], t2).unwrap();
    assert!(replaced.items[0].entity_created);
    assert_ne!(replaced.items[0].entity_id, entity_id);
    let replaced_entry = db
        .get_tree_entry("drop", "docs/report.txt")
        .unwrap()
        .unwrap();
    assert_eq!(
        replaced_entry.entity_id.as_deref(),
        Some(replaced.items[0].entity_id.as_str())
    );
}

#[test]
fn batch_ingest_rolls_back_atomically_on_any_error() {
    let db = MetaDb::open_in_memory().unwrap();
    let at = base_time();
    db.create_tree_at("drop", at).unwrap();
    let hash_a = blob("first-item");
    let hash_b = blob("second-item");

    let good = IngestBatchItem {
        tree_name: "drop".to_string(),
        virtual_path: "good/file.txt".to_string(),
        kind: EntityKind::File,
        blob_hash: Some(hash_a.clone()),
        blob_size: Some(hash_a_bytes()),
        meta_json: file_meta(at),
        source_id: Some("src".to_string()),
        rel_path: Some("good/file.txt".to_string()),
        clue: Some(IngestClueInput {
            source_host: "local".to_string(),
            orig_path: "/good/file.txt".to_string(),
            mtime: at,
        }),
    };
    let bad_path = IngestBatchItem {
        tree_name: "drop".to_string(),
        virtual_path: "../escape.txt".to_string(),
        kind: EntityKind::File,
        blob_hash: Some(hash_b.clone()),
        blob_size: Some(hash_b_bytes()),
        meta_json: file_meta(at),
        source_id: Some("src".to_string()),
        rel_path: Some("../escape.txt".to_string()),
        clue: Some(IngestClueInput {
            source_host: "local".to_string(),
            orig_path: "/bad".to_string(),
            mtime: at,
        }),
    };
    let error = db
        .ingest_batch_at(&[good.clone(), bad_path], at)
        .unwrap_err();
    assert!(matches!(error, DbError::Core(_)));
    assert!(db.list_entities().unwrap().is_empty());
    assert!(db.list_blobs().unwrap().is_empty());
    assert!(db.list_tree_entries("drop").unwrap().is_empty());
    assert!(db.list_ingest_clues().unwrap().is_empty());
    assert!(db.list_mirror_state("src").unwrap().is_empty());
    assert!(db.active_blob_hashes().unwrap().is_empty());

    // Failure after a blob/entity insert (size mismatch on the same hash) also
    // rolls the whole transaction back.
    let mut bad_size = good.clone();
    bad_size.virtual_path = "second/file.txt".to_string();
    bad_size.blob_size = Some(hash_a_bytes() + 1);
    bad_size.clue = None;
    bad_size.rel_path = None;
    let error = db.ingest_batch_at(&[good, bad_size], at).unwrap_err();
    assert!(matches!(error, DbError::InvalidData(_)));
    assert!(db.list_entities().unwrap().is_empty());
    assert!(db.list_blobs().unwrap().is_empty());
    assert!(db.list_tree_entries("drop").unwrap().is_empty());
    assert!(db.list_ingest_clues().unwrap().is_empty());
    assert!(db.list_mirror_state("src").unwrap().is_empty());

    // Bad meta_json on the second item (forbidden field) rolls back too.
    let hash_c = blob("third-item");
    let good2 = IngestBatchItem {
        blob_hash: Some(hash_c.clone()),
        blob_size: Some(hash_c_bytes()),
        virtual_path: "good2/file.txt".to_string(),
        meta_json: file_meta(at),
        ..good_item_template("drop")
    };
    let bad_meta = IngestBatchItem {
        tree_name: "drop".to_string(),
        virtual_path: "bad-meta.txt".to_string(),
        kind: EntityKind::File,
        blob_hash: Some(hash_c.clone()),
        blob_size: Some(hash_c_bytes()),
        meta_json: r#"{"mtime":"2026-12-26T12:00:00Z","mode":420,"xattr":{}}"#.to_string(),
        source_id: None,
        rel_path: None,
        clue: None,
    };
    let error = db.ingest_batch_at(&[good2, bad_meta], at).unwrap_err();
    assert!(matches!(error, DbError::Core(_)));
    assert!(db.list_entities().unwrap().is_empty());
    assert!(db.list_blobs().unwrap().is_empty());
    assert!(db.list_tree_entries("drop").unwrap().is_empty());
}

fn hash_a_bytes() -> u64 {
    b"first-item".len() as u64
}

fn hash_b_bytes() -> u64 {
    b"second-item".len() as u64
}

fn hash_c_bytes() -> u64 {
    b"third-item".len() as u64
}

fn good_item_template(tree_name: &str) -> IngestBatchItem {
    IngestBatchItem {
        tree_name: tree_name.to_string(),
        virtual_path: "template".to_string(),
        kind: EntityKind::File,
        blob_hash: None,
        blob_size: None,
        meta_json: String::new(),
        source_id: None,
        rel_path: None,
        clue: None,
    }
}

#[test]
fn entity_relations_reject_self_and_indirect_cycles_and_upsert_duplicates() {
    let db = MetaDb::open_in_memory().unwrap();
    let at = base_time();
    let meta = file_meta(at);
    for id in ["a", "b", "c"] {
        db.create_entity_at(
            NewEntityInput::new(EntityKind::Group, meta.clone()).with_id(id),
            at,
        )
        .unwrap();
    }

    db.add_entity_relation("a", "b", "contains").unwrap();
    db.add_entity_relation("b", "c", "contains").unwrap();

    // Self-cycle is rejected.
    let error = db.add_entity_relation("a", "a", "self").unwrap_err();
    assert!(matches!(
        error,
        DbError::RelationCycle { ref parent_id, ref child_id }
            if parent_id == "a" && child_id == "a"
    ));

    // Indirect cycle c -> a -> b -> c is rejected and leaves no partial row.
    let error = db.add_entity_relation("c", "a", "cycle").unwrap_err();
    assert!(matches!(
        error,
        DbError::RelationCycle { ref parent_id, ref child_id }
            if parent_id == "c" && child_id == "a"
    ));
    assert_eq!(db.list_all_entity_relations().unwrap().len(), 2);
    assert!(db
        .list_entity_relations("c")
        .unwrap()
        .iter()
        .all(|relation| relation.child_id != "a"));

    // Duplicate edge updates rel_name through ON CONFLICT without bypassing
    // the cycle check.
    db.add_entity_relation("a", "b", "updated-label").unwrap();
    let all = db.list_all_entity_relations().unwrap();
    assert_eq!(all.len(), 2);
    let edge = all
        .iter()
        .find(|relation| relation.parent_id == "a" && relation.child_id == "b")
        .unwrap();
    assert_eq!(edge.rel_name, "updated-label");

    // Reverse of an existing path is rejected as an indirect cycle.
    let error = db.add_entity_relation("b", "a", "reverse").unwrap_err();
    assert!(matches!(
        error,
        DbError::RelationCycle { ref parent_id, ref child_id }
            if parent_id == "b" && child_id == "a"
    ));

    // Diamond/shortcut edge a -> c is allowed (no path from c to a).
    db.add_entity_relation("a", "c", "shortcut").unwrap();
    assert_eq!(db.list_all_entity_relations().unwrap().len(), 3);

    // Relations list includes both parent and child roles.
    let b_relations = db.list_entity_relations("b").unwrap();
    assert!(b_relations
        .iter()
        .any(|relation| relation.parent_id == "a" && relation.child_id == "b"));
    assert!(b_relations
        .iter()
        .any(|relation| relation.parent_id == "b" && relation.child_id == "c"));

    // Self-loop and cycle attempts do not modify the table.
    assert_eq!(db.list_all_entity_relations().unwrap().len(), 3);
    assert!(db.remove_entity_relation("b", "c").unwrap());
    assert!(db.remove_entity_relation("a", "c").unwrap());
    // With only a -> b remaining, c -> a is acyclic and allowed.
    db.add_entity_relation("c", "a", "now-allowed").unwrap();
    assert_eq!(db.list_all_entity_relations().unwrap().len(), 2);
    assert!(!db.remove_entity_relation("missing", "edge").unwrap());

    // Missing endpoint entities are rejected.
    assert!(matches!(
        db.add_entity_relation("a", "missing-entity", "x")
            .unwrap_err(),
        DbError::NotFound(_)
    ));
    assert!(matches!(
        db.add_entity_relation("missing-entity", "a", "x")
            .unwrap_err(),
        DbError::NotFound(_)
    ));
}

#[test]
fn gc_active_set_preserves_orphans_by_default_and_prunes_after_grace() {
    let db = MetaDb::open_in_memory().unwrap();
    let old = Utc.with_ymd_and_hms(2026, 1, 1, 0, 0, 0).unwrap();
    let now = Utc.with_ymd_and_hms(2026, 1, 10, 0, 0, 0).unwrap();
    let grace = default_orphan_grace();
    assert_eq!(grace, Duration::days(7));
    db.create_tree_at("gc-tree", old).unwrap();

    // A tree-tracked file has two versions; both hashes stay active.
    let hash_v1 = blob("gc-version-1");
    let hash_v2 = blob("gc-version-2");
    let base_item = IngestBatchItem {
        tree_name: "gc-tree".to_string(),
        virtual_path: "live/file.txt".to_string(),
        kind: EntityKind::File,
        blob_hash: Some(hash_v1.clone()),
        blob_size: Some(b"gc-version-1".len() as u64),
        meta_json: file_meta(old),
        source_id: Some("src".to_string()),
        rel_path: Some("file.txt".to_string()),
        clue: Some(IngestClueInput {
            source_host: "local".to_string(),
            orig_path: "/live/file.txt".to_string(),
            mtime: old,
        }),
    };
    let live_result = db
        .ingest_batch_at(std::slice::from_ref(&base_item), old)
        .unwrap();
    let live_entity_id = live_result.items[0].entity_id.clone();
    let mut second_item = base_item;
    second_item.blob_hash = Some(hash_v2.clone());
    second_item.blob_size = Some(b"gc-version-2".len() as u64);
    second_item.meta_json = file_meta(old + Duration::days(1));
    second_item.clue = None;
    db.ingest_batch_at(&[second_item], old + Duration::days(1))
        .unwrap();
    assert_eq!(
        db.get_entity(&live_entity_id).unwrap().unwrap().blob_hash,
        Some(hash_v2.clone())
    );
    let active = db.active_blob_hashes().unwrap();
    assert_eq!(
        active,
        BTreeSet::from([hash_v1.clone(), hash_v2.clone()]),
        "historical version hashes must remain active"
    );
    assert!(db.list_orphan_entities().unwrap().is_empty());

    // Old orphan file entity created directly (has version 1 / blob row).
    let hash_orphan_blob = blob("orphan-blob");
    db.record_blob_at(&hash_orphan_blob, b"orphan-blob".len() as u64, old)
        .unwrap();
    db.create_entity_at(
        NewEntityInput::new(EntityKind::File, file_meta(old))
            .with_id("orphan-old")
            .with_blob_hash(hash_orphan_blob.clone()),
        old,
    )
    .unwrap();

    // Old orphan created through batch, then detached from its tree entry so
    // it also carries ingest clue, mirror state, AI semantics and embedding.
    let hash_orphan_two = blob("orphan-two");
    let orphan_two_result = db
        .ingest_batch_at(
            &[IngestBatchItem {
                tree_name: "gc-tree".to_string(),
                virtual_path: "orphan-clue/file.txt".to_string(),
                kind: EntityKind::File,
                blob_hash: Some(hash_orphan_two.clone()),
                blob_size: Some(b"orphan-two".len() as u64),
                meta_json: file_meta(old),
                source_id: Some("src".to_string()),
                rel_path: Some("orphan-clue.txt".to_string()),
                clue: Some(IngestClueInput {
                    source_host: "local".to_string(),
                    orig_path: "/orphan-clue/file.txt".to_string(),
                    mtime: old,
                }),
            }],
            old,
        )
        .unwrap();
    let orphan_two_id = orphan_two_result.items[0].entity_id.clone();
    db.remove_tree_entry("gc-tree", "orphan-clue/file.txt")
        .unwrap();
    db.upsert_ai_semantic_at(
        &AiSemanticInput {
            entity_id: orphan_two_id.clone(),
            description: Some("orphan semantic text".to_string()),
            tags_json: Some(r#"["orphan"]"#.to_string()),
            status: AiSemanticStatus::Pending,
            model: Some("model".to_string()),
        },
        old,
    )
    .unwrap();
    db.store_embedding_at(&orphan_two_id, "external-model", &test_vec(4, 2.0), old)
        .unwrap();

    // Entities participating only in relations are not orphans.
    for id in ["rel-a", "rel-b"] {
        db.create_entity_at(
            NewEntityInput::new(EntityKind::Group, file_meta(old)).with_id(id),
            old,
        )
        .unwrap();
    }
    db.add_entity_relation("rel-a", "rel-b", "contains")
        .unwrap();

    // Default (prune_orphans=false) keeps all orphans even past grace.
    let report = db.gc_orphan_entities(false, now, grace).unwrap();
    assert_eq!(report.total_orphans, 2);
    assert_eq!(report.eligible_orphans, 2);
    assert_eq!(report.pruned_entities, 0);
    assert_eq!(db.list_orphan_entities().unwrap().len(), 2);
    assert!(db.get_entity("orphan-old").unwrap().is_some());
    assert!(db.get_entity(&orphan_two_id).unwrap().is_some());

    // prune_orphans=true with a grace longer than the orphan age keeps them.
    let report = db
        .gc_orphan_entities(true, now, Duration::days(10))
        .unwrap();
    assert_eq!(report.total_orphans, 2);
    assert_eq!(report.eligible_orphans, 0);
    assert_eq!(report.pruned_entities, 0);
    assert_eq!(db.list_orphan_entities().unwrap().len(), 2);

    // prune_orphans=true with a 7-day grace deletes only old orphans and
    // their dependent rows.
    let report = db.gc_orphan_entities(true, now, grace).unwrap();
    assert_eq!(report.total_orphans, 2);
    assert_eq!(report.eligible_orphans, 2);
    assert_eq!(report.pruned_entities, 2);
    assert!(db.list_orphan_entities().unwrap().is_empty());
    assert!(db.get_entity("orphan-old").unwrap().is_none());
    assert!(db.get_entity(&orphan_two_id).unwrap().is_none());
    assert!(db.list_entity_versions(&orphan_two_id).unwrap().is_empty());
    assert!(db
        .list_ingest_clues_for_entity(&orphan_two_id)
        .unwrap()
        .is_empty());
    assert!(db.get_ai_semantic(&orphan_two_id).unwrap().is_none());
    assert!(db.get_embedding(&orphan_two_id).unwrap().is_none());
    assert!(db
        .search_semantics("orphan", None)
        .unwrap()
        .results
        .is_empty());
    // Relation-referenced and tree-referenced entities survive.
    assert!(db.get_entity("rel-a").unwrap().is_some());
    assert!(db.get_entity("rel-b").unwrap().is_some());
    assert!(db.get_entity(&live_entity_id).unwrap().is_some());

    // Pruned entities release their version hashes from the active set.
    let active = db.active_blob_hashes().unwrap();
    assert!(active.contains(&hash_v1));
    assert!(active.contains(&hash_v2));
    assert!(!active.contains(&hash_orphan_blob));
    assert!(!active.contains(&hash_orphan_two));
    assert!(db
        .list_inactive_blobs()
        .unwrap()
        .iter()
        .any(|blob| blob.hash == hash_orphan_blob));

    // Deleting an inactive blob synchronously removes pointing mirror_state.
    assert!(db
        .get_mirror_state("src", "orphan-clue.txt")
        .unwrap()
        .is_some());
    assert!(db.delete_blob(&hash_orphan_two).unwrap());
    assert!(db.get_blob(&hash_orphan_two).unwrap().is_none());
    assert!(db
        .get_mirror_state("src", "orphan-clue.txt")
        .unwrap()
        .is_none());
    assert!(!db.delete_blob(&hash_orphan_two).unwrap());

    // Deleting an active blob is rejected.
    let error = db.delete_blob(&hash_v2).unwrap_err();
    assert!(matches!(error, DbError::InvalidData(_)));
    assert!(db.get_blob(&hash_v2).unwrap().is_some());

    // Orphans within the grace period are retained until they age out.
    let new_now = old + Duration::days(2);
    db.create_entity_at(
        NewEntityInput::new(EntityKind::Group, file_meta(new_now)).with_id("new-orphan"),
        new_now,
    )
    .unwrap();
    let report = db.gc_orphan_entities(true, new_now, grace).unwrap();
    assert_eq!(report.total_orphans, 1);
    assert_eq!(report.eligible_orphans, 0);
    assert_eq!(report.pruned_entities, 0);
    assert!(db.get_entity("new-orphan").unwrap().is_some());

    let later = new_now + Duration::days(8);
    let report = db.gc_orphan_entities(true, later, grace).unwrap();
    assert_eq!(report.total_orphans, 1);
    assert_eq!(report.eligible_orphans, 1);
    assert_eq!(report.pruned_entities, 1);
    assert!(db.get_entity("new-orphan").unwrap().is_none());
}

#[test]
fn ai_semantics_fts5_triggers_sync_insert_update_delete_and_limit_clamps() {
    let db = MetaDb::open_in_memory().unwrap();
    let at = base_time();
    let hash = blob("ai-file");
    db.record_blob_at(&hash, 3, at).unwrap();
    let mut entity_ids = Vec::new();
    for index in 0..3 {
        let id = format!("entity-{index}");
        db.create_entity_at(
            NewEntityInput::new(EntityKind::File, file_meta(at))
                .with_id(&id)
                .with_blob_hash(hash.clone()),
            at,
        )
        .unwrap();
        entity_ids.push(id);
    }
    let entity0 = entity_ids[0].clone();
    let entity1 = entity_ids[1].clone();
    let entity2 = entity_ids[2].clone();

    db.upsert_ai_semantic_at(
        &AiSemanticInput {
            entity_id: entity0.clone(),
            description: Some("alpha beta document".to_string()),
            tags_json: Some(r#"["red","green"]"#.to_string()),
            status: AiSemanticStatus::Pending,
            model: Some("model-a".to_string()),
        },
        at,
    )
    .unwrap();
    db.upsert_ai_semantic_at(
        &AiSemanticInput {
            entity_id: entity1.clone(),
            description: Some("delta gamma".to_string()),
            tags_json: Some(r#"["blue"]"#.to_string()),
            status: AiSemanticStatus::Done,
            model: Some("model-b".to_string()),
        },
        at + Duration::seconds(1),
    )
    .unwrap();

    // Description and tags_json are both indexed via triggers.
    let result = db.search_semantics("alpha", None).unwrap();
    assert_eq!(result.limit, 50);
    assert_eq!(result.results.len(), 1);
    assert_eq!(result.results[0].entity_id, entity0);
    assert_eq!(
        result.results[0].description.as_deref(),
        Some("alpha beta document")
    );
    assert_eq!(result.results[0].status, AiSemanticStatus::Pending);
    assert_eq!(result.results[0].model.as_deref(), Some("model-a"));

    let result = db.search_semantics("red", None).unwrap();
    assert_eq!(result.results.len(), 1);
    assert_eq!(result.results[0].entity_id, entity0);

    let result = db.search_semantics("delta", None).unwrap();
    assert_eq!(result.results[0].entity_id, entity1);

    // Updating through ON CONFLICT fires the UPDATE trigger and removes old
    // tokens from the FTS index.
    db.upsert_ai_semantic_at(
        &AiSemanticInput {
            entity_id: entity0.clone(),
            description: Some("omega description".to_string()),
            tags_json: Some(r#"["yellow"]"#.to_string()),
            status: AiSemanticStatus::Done,
            model: Some("model-a2".to_string()),
        },
        at + Duration::seconds(2),
    )
    .unwrap();
    assert!(db
        .search_semantics("alpha", None)
        .unwrap()
        .results
        .is_empty());
    assert!(db.search_semantics("red", None).unwrap().results.is_empty());
    let result = db.search_semantics("omega", None).unwrap();
    assert_eq!(result.results.len(), 1);
    assert_eq!(result.results[0].entity_id, entity0);
    assert_eq!(result.results[0].status, AiSemanticStatus::Done);
    assert_eq!(result.results[0].model.as_deref(), Some("model-a2"));
    assert_eq!(
        db.search_semantics("yellow", None).unwrap().results[0].entity_id,
        entity0
    );

    // Pending listing only returns pending rows.
    db.upsert_ai_semantic_at(
        &AiSemanticInput {
            entity_id: entity2.clone(),
            description: Some("pending item".to_string()),
            tags_json: None,
            status: AiSemanticStatus::Pending,
            model: None,
        },
        at,
    )
    .unwrap();
    let pending = db.list_ai_pending().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].entity_id, entity2);
    assert_eq!(pending[0].status, AiSemanticStatus::Pending);
    assert_eq!(db.list_ai_semantics().unwrap().len(), 3);
    assert_eq!(
        db.list_ai_semantics_by_status(AiSemanticStatus::Done)
            .unwrap()
            .len(),
        2
    );

    // Limit defaults to 50 and clamps to 1..=200.
    for (index, entity_id) in entity_ids.iter().enumerate() {
        db.upsert_ai_semantic(&AiSemanticInput {
            entity_id: entity_id.clone(),
            description: Some(format!("sharedtoken document {index}")),
            tags_json: None,
            status: AiSemanticStatus::Pending,
            model: None,
        })
        .unwrap();
    }
    let result = db.search_semantics("sharedtoken", None).unwrap();
    assert_eq!(result.limit, 50);
    assert_eq!(result.results.len(), 3);
    let result = db.search_semantics("sharedtoken", Some(1)).unwrap();
    assert_eq!(result.limit, 1);
    assert_eq!(result.results.len(), 1);
    let result = db.search_semantics("sharedtoken", Some(0)).unwrap();
    assert_eq!(result.limit, 1);
    assert_eq!(result.results.len(), 1);
    let result = db.search_semantics("sharedtoken", Some(1000)).unwrap();
    assert_eq!(result.limit, 200);
    assert_eq!(result.results.len(), 3);
    let result = db.search_semantics("   ", Some(500)).unwrap();
    assert_eq!(result.limit, 200);
    assert!(result.results.is_empty());

    // Delete trigger removes FTS rows and keeps counts aligned.
    assert!(db.delete_ai_semantic(&entity0).unwrap());
    assert!(db.get_ai_semantic(&entity0).unwrap().is_none());
    assert!(!db.delete_ai_semantic(&entity0).unwrap());
    let result = db.search_semantics("sharedtoken", None).unwrap();
    assert_eq!(result.results.len(), 2);
    assert!(result.results.iter().all(|hit| hit.entity_id != entity0));
    db.with_raw_connection(|conn| {
        let fts_count: i64 =
            conn.query_row("SELECT COUNT(*) FROM ai_semantics_fts", [], |r| r.get(0))?;
        let semantics_count: i64 =
            conn.query_row("SELECT COUNT(*) FROM ai_semantics", [], |r| r.get(0))?;
        assert_eq!(fts_count, semantics_count);
        Ok(())
    })
    .unwrap();

    db.delete_ai_semantic(&entity1).unwrap();
    db.delete_ai_semantic(&entity2).unwrap();
    assert!(db
        .search_semantics("sharedtoken", None)
        .unwrap()
        .results
        .is_empty());
    db.with_raw_connection(|conn| {
        let fts_count: i64 =
            conn.query_row("SELECT COUNT(*) FROM ai_semantics_fts", [], |r| r.get(0))?;
        assert_eq!(fts_count, 0);
        Ok(())
    })
    .unwrap();
}

#[test]
fn external_embeddings_are_normalized_and_vector_search_works() {
    // Shared cosine helper and encoding primitives.
    assert!((cosine_similarity(&[1.0, 0.0], &[1.0, 0.0]) - 1.0).abs() < 1e-6);
    assert!((cosine_similarity(&[1.0, 0.0], &[-1.0, 0.0]) + 1.0).abs() < 1e-6);
    assert_eq!(cosine_similarity(&[1.0, 0.0], &[0.0, 1.0]), 0.0);
    assert_eq!(cosine_similarity(&[0.0, 0.0], &[1.0, 0.0]), 0.0);
    assert_eq!(cosine_similarity(&[1.0, 0.0], &[1.0, 0.0, 0.0]), 0.0);
    assert_eq!(cosine_similarity(&[f32::NAN], &[1.0]), 0.0);

    let normalized = normalize_embedding_f32(&[3.0, 4.0]).unwrap();
    assert!((normalized[0] - 0.6).abs() < 1e-6);
    assert!((normalized[1] - 0.8).abs() < 1e-6);
    assert!((l2_norm(&normalized) - 1.0).abs() < 1e-6);

    let values = vec![1.0f32, -2.5, 0.0];
    let bytes = encode_embedding_f32_le(&values).unwrap();
    assert_eq!(bytes.len(), 12);
    assert_eq!(&bytes[0..4], &1.0f32.to_le_bytes());
    assert_eq!(decode_embedding_f32_le(&bytes).unwrap(), values);
    assert!(encode_embedding_f32_le(&[]).is_err());
    assert!(encode_embedding_f32_le(&[f32::INFINITY]).is_err());
    assert!(decode_embedding_f32_le(&[1, 2, 3]).is_err());

    let db = MetaDb::open_in_memory().unwrap();
    let at = base_time();
    let hash = blob("vec-file");
    db.record_blob_at(&hash, 3, at).unwrap();
    for id in ["vec-cat", "vec-dog", "vec-space"] {
        db.create_entity_at(
            NewEntityInput::new(EntityKind::File, file_meta(at))
                .with_id(id)
                .with_blob_hash(hash.clone()),
            at,
        )
        .unwrap();
    }
    db.upsert_ai_semantic_at(
        &AiSemanticInput {
            entity_id: "vec-cat".to_string(),
            description: Some("feline cat meows".to_string()),
            tags_json: Some(r#"["animal","pet"]"#.to_string()),
            status: AiSemanticStatus::Done,
            model: Some("sem-model".to_string()),
        },
        at,
    )
    .unwrap();
    db.upsert_ai_semantic_at(
        &AiSemanticInput {
            entity_id: "vec-dog".to_string(),
            description: Some("canine dog barks".to_string()),
            tags_json: Some(r#"["animal","pet"]"#.to_string()),
            status: AiSemanticStatus::Done,
            model: Some("sem-model".to_string()),
        },
        at,
    )
    .unwrap();
    db.upsert_ai_semantic_at(
        &AiSemanticInput {
            entity_id: "vec-space".to_string(),
            description: Some("rocket galaxy orbit".to_string()),
            tags_json: Some(r#"["space"]"#.to_string()),
            status: AiSemanticStatus::Pending,
            model: Some("sem-model".to_string()),
        },
        at,
    )
    .unwrap();

    let mut cat = vec![0.0f32; VEC0_DIMENSION];
    cat[0] = 3.0;
    cat[1] = 4.0;
    let mut dog = vec![0.0f32; VEC0_DIMENSION];
    dog[0] = 1.0;
    let mut space = vec![0.0f32; VEC0_DIMENSION];
    space[1] = 1.0;

    // Non-unit input vectors are stored L2-normalized.
    let cat_embedding = db
        .store_embedding_at("vec-cat", "external-model", &cat, at)
        .unwrap();
    assert_eq!(cat_embedding.model, "external-model");
    assert_eq!(cat_embedding.dim, VEC0_DIMENSION);
    assert_eq!(cat_embedding.embedding.len(), VEC0_DIMENSION);
    assert!((l2_norm(&cat_embedding.embedding) - 1.0).abs() < 1e-5);
    assert!((cat_embedding.embedding[0] - 0.6).abs() < 1e-5);
    assert!((cat_embedding.embedding[1] - 0.8).abs() < 1e-5);
    let dog_embedding = db
        .store_embedding_at("vec-dog", "external-model", &dog, at)
        .unwrap();
    assert_eq!(dog_embedding.dim, VEC0_DIMENSION);
    db.store_embedding_at("vec-space", "external-model", &space, at)
        .unwrap();
    assert_eq!(db.list_embeddings().unwrap().len(), 3);
    assert_eq!(
        db.get_embedding("vec-cat").unwrap().unwrap().embedding,
        cat_embedding.embedding
    );

    // Persisted embedding_f32 is normalized little-endian f32 with dim * 4 bytes.
    db.with_raw_connection(|conn| {
        let (dim, blob_bytes): (i64, Vec<u8>) = conn.query_row(
            "SELECT dim, embedding_f32 FROM ai_semantics_embeddings WHERE entity_id = 'vec-space'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        assert_eq!(dim as usize, VEC0_DIMENSION);
        assert_eq!(blob_bytes.len(), VEC0_DIMENSION * 4);
        let decoded = decode_embedding_f32_le(&blob_bytes).unwrap();
        assert!((l2_norm(&decoded) - 1.0).abs() < 1e-5);
        Ok(())
    })
    .unwrap();

    // A non-unit query ranks cat first with exact cosine scores.
    let mut query = vec![0.0f32; VEC0_DIMENSION];
    query[0] = 6.0;
    query[1] = 8.0;
    let result = db.search_vector(&query, Some(5)).unwrap();
    assert_eq!(result.backend, VecBackend::ExactCosine);
    assert_eq!(result.limit, 5);
    assert_eq!(result.results.len(), 3);
    let ids: Vec<&str> = result
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    assert_eq!(ids, vec!["vec-cat", "vec-space", "vec-dog"]);
    assert!((result.results[0].score - 1.0).abs() < 1e-5);
    assert!((result.results[1].score - 0.8).abs() < 1e-5);
    assert!((result.results[2].score - 0.6).abs() < 1e-5);
    assert_eq!(
        result.results[0].description.as_deref(),
        Some("feline cat meows")
    );
    assert_eq!(result.results[0].status, Some(AiSemanticStatus::Done));
    assert_eq!(result.results[0].model.as_deref(), Some("sem-model"));
    assert_eq!(result.results[0].embedding_model, "external-model");
    assert!(result.results[0].score >= result.results[1].score);
    assert!(result.results[1].score >= result.results[2].score);

    // Scaling a positive query by k does not change ranking or scores.
    let mut scaled_query = vec![0.0f32; VEC0_DIMENSION];
    scaled_query[0] = 42.0;
    scaled_query[1] = 56.0;
    let scaled = db.search_vector(&scaled_query, Some(5)).unwrap();
    assert_eq!(scaled.results.len(), result.results.len());
    for (left, right) in scaled.results.iter().zip(result.results.iter()) {
        assert_eq!(left.entity_id, right.entity_id);
        assert!((left.score - right.score).abs() < 1e-5);
    }

    // Limit defaulting and clamping.
    assert_eq!(db.search_vector(&query, None).unwrap().limit, 50);
    let clamped_low = db.search_vector(&query, Some(0)).unwrap();
    assert_eq!(clamped_low.limit, 1);
    assert_eq!(clamped_low.results.len(), 1);
    let clamped_high = db.search_vector(&query, Some(999)).unwrap();
    assert_eq!(clamped_high.limit, 200);
    assert_eq!(clamped_high.results.len(), 3);

    // Custom model/dimension roundtrip; only matching dimensions are scored.
    let custom = vec![1.0f32, 0.0, 0.0];
    let record = db
        .store_embedding_at("vec-space", "custom-model", &custom, at)
        .unwrap();
    assert_eq!(record.model, "custom-model");
    assert_eq!(record.dim, 3);
    assert_eq!(record.embedding, custom);
    let loaded = db.get_embedding("vec-space").unwrap().unwrap();
    assert_eq!(loaded.model, "custom-model");
    assert_eq!(loaded.dim, 3);
    assert_eq!(loaded.embedding, custom);
    let result = db.search_vector(&[1.0, 0.0, 0.0], None).unwrap();
    assert_eq!(result.results.len(), 1);
    assert_eq!(result.results[0].entity_id, "vec-space");
    assert!(result.results[0].score > 0.99);

    // Non-default dimensions are never scored against a different dimension.
    let result = db.search_vector(&query, None).unwrap();
    assert_eq!(result.results.len(), 2);
    assert!(result
        .results
        .iter()
        .all(|hit| hit.entity_id != "vec-space"));

    assert!(matches!(
        db.store_embedding("missing-entity", "m", &[1.0])
            .unwrap_err(),
        DbError::NotFound(_)
    ));

    // Deleting an embedding removes it from subsequent searches.
    assert!(db.delete_embedding("vec-space").unwrap());
    assert!(db.get_embedding("vec-space").unwrap().is_none());
    assert!(!db.delete_embedding("vec-space").unwrap());
    let result = db.search_vector(&[1.0, 0.0, 0.0], None).unwrap();
    assert!(result.results.is_empty());
}

#[test]
fn non_unit_vector_scaling_preserves_cosine_and_l2_ranking() {
    for dim in [3usize, VEC0_DIMENSION] {
        let db = MetaDb::open_in_memory().unwrap();
        let at = base_time();
        let hash = blob(&format!("rank-{dim}"));
        db.record_blob_at(&hash, 1, at).unwrap();
        let ids = ["rank-b", "rank-a", "rank-d", "rank-c"];
        for id in ids {
            db.create_entity_at(
                NewEntityInput::new(EntityKind::File, file_meta(at))
                    .with_id(id)
                    .with_blob_hash(hash.clone()),
                at,
            )
            .unwrap();
        }

        let mut query = vec![0.0f32; dim];
        query[0] = 4.0;
        query[1] = 1.0;
        let mut vectors = Vec::new();
        let make = |first: f32, second: f32| {
            let mut vector = vec![0.0f32; dim];
            vector[0] = first;
            vector[1] = second;
            vector
        };
        let stored = [
            ("rank-b", make(2.0, 0.5)),
            ("rank-a", make(5.0, 0.0)),
            ("rank-d", make(0.0, 3.0)),
            ("rank-c", make(-2.0, 0.0)),
        ];
        for (id, vector) in &stored {
            db.store_embedding_at(id, "external-model", vector, at)
                .unwrap();
            vectors.push((*id, normalize_embedding_f32(vector).unwrap()));
        }

        let base = db.search_vector(&query, Some(10)).unwrap();
        let scaled = db
            .search_vector(
                &query.iter().map(|value| value * 7.0).collect::<Vec<_>>(),
                Some(10),
            )
            .unwrap();
        let base_order: Vec<&str> = base
            .results
            .iter()
            .map(|hit| hit.entity_id.as_str())
            .collect();
        let scaled_order: Vec<&str> = scaled
            .results
            .iter()
            .map(|hit| hit.entity_id.as_str())
            .collect();
        assert_eq!(base_order, vec!["rank-b", "rank-a", "rank-d", "rank-c"]);
        assert_eq!(scaled_order, base_order);
        for (left, right) in scaled.results.iter().zip(base.results.iter()) {
            assert!((left.score - right.score).abs() < 1e-5);
        }

        // Stored vectors are unit length.
        for (id, _) in &vectors {
            let loaded = db.get_embedding(id).unwrap().unwrap();
            assert!((l2_norm(&loaded.embedding) - 1.0).abs() < 1e-5);
        }

        // For L2-normalized vectors, ascending Euclidean distance order and
        // descending cosine similarity order are mathematically identical.
        let normalized_query = normalize_embedding_f32(&query).unwrap();
        let mut by_l2: Vec<(usize, f64)> = vectors
            .iter()
            .enumerate()
            .map(|(index, (_, vector))| (index, squared_euclidean(&normalized_query, vector)))
            .collect();
        by_l2.sort_by(|left, right| {
            left.1
                .total_cmp(&right.1)
                .then_with(|| vectors[left.0].0.cmp(vectors[right.0].0))
        });
        let l2_order: Vec<&str> = by_l2.iter().map(|(i, _)| vectors[*i].0).collect();
        assert_eq!(l2_order, base_order);

        let mut by_cosine: Vec<(usize, f32)> = vectors
            .iter()
            .enumerate()
            .map(|(index, (_, vector))| (index, cosine_similarity(&normalized_query, vector)))
            .collect();
        by_cosine.sort_by(|left, right| {
            right
                .1
                .total_cmp(&left.1)
                .then_with(|| vectors[left.0].0.cmp(vectors[right.0].0))
        });
        let cosine_order: Vec<&str> = by_cosine.iter().map(|(i, _)| vectors[*i].0).collect();
        assert_eq!(cosine_order, base_order);
        for (hit, (_, vector)) in base.results.iter().zip(
            base_order
                .iter()
                .map(|id| vectors.iter().find(|(known, _)| known == id).unwrap()),
        ) {
            let expected = cosine_similarity(&normalized_query, vector);
            assert!((hit.score - expected).abs() < 1e-5);
        }
    }
}

#[test]
fn zero_nan_inf_vectors_are_rejected_on_store_and_search() {
    let db = MetaDb::open_in_memory().unwrap();
    let at = base_time();
    let hash = blob("invalid-vectors");
    db.record_blob_at(&hash, 1, at).unwrap();
    db.create_entity_at(
        NewEntityInput::new(EntityKind::File, file_meta(at))
            .with_id("vec-target")
            .with_blob_hash(hash),
        at,
    )
    .unwrap();

    let invalid_vectors: Vec<Vec<f32>> = vec![
        vec![],
        vec![0.0, 0.0],
        vec![0.0, 0.0, 0.0, 0.0],
        vec![f32::NAN, 1.0],
        vec![1.0, f32::NAN],
        vec![f32::INFINITY, 1.0],
        vec![1.0, f32::NEG_INFINITY],
    ];
    for vector in invalid_vectors {
        assert!(matches!(
            normalize_embedding_f32(&vector).unwrap_err(),
            DbError::InvalidData(_)
        ));
        assert!(matches!(
            db.store_embedding("vec-target", "external-model", &vector)
                .unwrap_err(),
            DbError::InvalidData(_)
        ));
        assert!(matches!(
            db.search_vector(&vector, None).unwrap_err(),
            DbError::InvalidData(_)
        ));
    }
    assert!(db.get_embedding("vec-target").unwrap().is_none());
    assert!(db
        .search_vector(&[1.0, 0.0], None)
        .unwrap()
        .results
        .is_empty());
}

fn install_vec0_standin(db: &mut MetaDb) {
    db.with_raw_connection(|conn| {
        conn.execute_batch(
            "CREATE TABLE ai_semantics_vec (
                 entity_id TEXT PRIMARY KEY,
                 embedding float[128] NOT NULL
             );",
        )
    })
    .unwrap();
    db.enable_vec0_standin();
    assert_eq!(db.vec_backend(), VecBackend::SqliteVec);
}

#[test]
fn vec0_standin_search_vector_drives_sqlite_vec_branch_and_matches_exact_cosine() {
    let at = base_time();
    let hash = blob("vec0-ordering");
    let stored_vectors: [(&str, [f32; 2]); 4] = [
        ("order-b", [2.0, 0.5]),
        ("order-a", [5.0, 0.0]),
        ("order-d", [0.0, 3.0]),
        ("order-c", [-2.0, 0.0]),
    ];

    let exact_db = MetaDb::open_in_memory().unwrap();
    let mut vec_db = MetaDb::open_in_memory().unwrap();
    install_vec0_standin(&mut vec_db);

    for db in [&exact_db, &vec_db] {
        db.record_blob_at(&hash, 1, at).unwrap();
        for (id, _) in stored_vectors {
            db.create_entity_at(
                NewEntityInput::new(EntityKind::File, file_meta(at))
                    .with_id(id)
                    .with_blob_hash(hash.clone()),
                at,
            )
            .unwrap();
        }
        db.create_entity_at(
            NewEntityInput::new(EntityKind::File, file_meta(at))
                .with_id("order-custom")
                .with_blob_hash(hash.clone()),
            at,
        )
        .unwrap();
        for (id, pair) in stored_vectors {
            let mut vector = vec![0.0f32; VEC0_DIMENSION];
            vector[0] = pair[0];
            vector[1] = pair[1];
            db.store_embedding_at(id, "external-model", &vector, at)
                .unwrap();
        }
        db.store_embedding_at("order-custom", "external-model", &[1.0, 0.0, 0.0], at)
            .unwrap();
    }

    // With the stand-in backend active, store_embedding_at must write the same
    // normalized bytes to both the base table and the vec0 index, and keep
    // non-128-dim embeddings out of vec0.
    vec_db
        .with_raw_connection(|conn| {
            let mismatched: i64 = conn.query_row(
                "SELECT COUNT(*) FROM ai_semantics_embeddings e
                 JOIN ai_semantics_vec v ON v.entity_id = e.entity_id
                 WHERE v.embedding != e.embedding_f32",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(
                mismatched, 0,
                "vec0 stand-in must hold normalized base bytes"
            );
            let rows: i64 = conn.query_row("SELECT COUNT(*) FROM ai_semantics_vec", [], |row| {
                row.get(0)
            })?;
            assert_eq!(rows, 4, "only 128-dim embeddings belong in vec0");
            let custom: i64 = conn.query_row(
                "SELECT COUNT(*) FROM ai_semantics_vec WHERE entity_id = 'order-custom'",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(custom, 0);
            Ok(())
        })
        .unwrap();

    let mut query = vec![0.0f32; VEC0_DIMENSION];
    query[0] = 4.0;
    query[1] = 1.0;

    // The search actually takes the SqliteVec branch (stand-in query,
    // hydration, and exact re-ranking) and matches the exact cosine backend.
    let vec_result = vec_db.search_vector(&query, Some(10)).unwrap();
    assert_eq!(vec_result.backend, VecBackend::SqliteVec);
    let exact_result = exact_db.search_vector(&query, Some(10)).unwrap();
    assert_eq!(exact_result.backend, VecBackend::ExactCosine);
    let vec_ids: Vec<&str> = vec_result
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    let exact_ids: Vec<&str> = exact_result
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    assert_eq!(vec_ids, vec!["order-b", "order-a", "order-d", "order-c"]);
    assert_eq!(vec_ids, exact_ids);
    for (vec_hit, exact_hit) in vec_result.results.iter().zip(exact_result.results.iter()) {
        assert_eq!(vec_hit.entity_id, exact_hit.entity_id);
        assert!((vec_hit.score - exact_hit.score).abs() < 1e-6);
    }

    // Limit truncation through the vec0 branch matches exact cosine.
    let vec_limited = vec_db.search_vector(&query, Some(2)).unwrap();
    assert_eq!(vec_limited.backend, VecBackend::SqliteVec);
    let exact_limited = exact_db.search_vector(&query, Some(2)).unwrap();
    let vec_limited_ids: Vec<&str> = vec_limited
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    let exact_limited_ids: Vec<&str> = exact_limited
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    assert_eq!(vec_limited_ids, exact_limited_ids);
    assert_eq!(vec_limited_ids, vec!["order-b", "order-a"]);

    // Scaling a positive query preserves the vec0 ranking.
    let scaled_query: Vec<f32> = query.iter().map(|value| value * 7.0).collect();
    let vec_scaled = vec_db.search_vector(&scaled_query, Some(10)).unwrap();
    assert_eq!(vec_scaled.backend, VecBackend::SqliteVec);
    let vec_scaled_ids: Vec<&str> = vec_scaled
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    assert_eq!(vec_scaled_ids, vec_ids);

    // A non-128-dim query bypasses vec0 even when the backend is SqliteVec.
    let custom_result = vec_db.search_vector(&[1.0, 0.0, 0.0], None).unwrap();
    assert_eq!(custom_result.backend, VecBackend::ExactCosine);
    assert_eq!(custom_result.results.len(), 1);
    assert_eq!(custom_result.results[0].entity_id, "order-custom");
}

#[test]
fn vec0_standin_search_vector_matches_exact_cosine_at_top_k_tie_boundary() {
    let at = base_time();
    let hash = blob("vec0-ties");
    let exact_db = MetaDb::open_in_memory().unwrap();
    let mut vec_db = MetaDb::open_in_memory().unwrap();
    install_vec0_standin(&mut vec_db);

    for db in [&exact_db, &vec_db] {
        db.record_blob_at(&hash, 1, at).unwrap();
        for id in ["best", "tie-a", "tie-b", "tie-c"] {
            db.create_entity_at(
                NewEntityInput::new(EntityKind::File, file_meta(at))
                    .with_id(id)
                    .with_blob_hash(hash.clone()),
                at,
            )
            .unwrap();
        }
        let mut best = vec![0.0f32; VEC0_DIMENSION];
        best[0] = 3.0;
        let mut tied = vec![0.0f32; VEC0_DIMENSION];
        tied[1] = 5.0;
        db.store_embedding_at("best", "external-model", &best, at)
            .unwrap();
        for id in ["tie-a", "tie-b", "tie-c"] {
            db.store_embedding_at(id, "external-model", &tied, at)
                .unwrap();
        }
    }

    let mut query = vec![0.0f32; VEC0_DIMENSION];
    query[0] = 2.0;

    let exact = exact_db.search_vector(&query, Some(2)).unwrap();
    let exact_ids: Vec<&str> = exact
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    assert_eq!(exact_ids, vec!["best", "tie-a"]);

    // The stand-in orders equal-distance ties by descending entity_id, so a
    // naive k=limit query would return "tie-c" at the boundary. Tie expansion
    // must include every tied row and re-rank them deterministically.
    let vec = vec_db.search_vector(&query, Some(2)).unwrap();
    assert_eq!(vec.backend, VecBackend::SqliteVec);
    let vec_ids: Vec<&str> = vec
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    assert_eq!(vec_ids, exact_ids);
    for (left, right) in vec.results.iter().zip(exact.results.iter()) {
        assert_eq!(left.entity_id, right.entity_id);
        assert!((left.score - right.score).abs() < 1e-6);
    }

    // Same guarantee for a larger K that also cuts through the tie group.
    let exact3 = exact_db.search_vector(&query, Some(3)).unwrap();
    let vec3 = vec_db.search_vector(&query, Some(3)).unwrap();
    assert_eq!(vec3.backend, VecBackend::SqliteVec);
    let exact3_ids: Vec<&str> = exact3
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    let vec3_ids: Vec<&str> = vec3
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    assert_eq!(vec3_ids, exact3_ids);
    assert_eq!(vec3_ids, vec!["best", "tie-a", "tie-b"]);
}

#[test]
fn vec0_standin_search_vector_matches_exact_cosine_for_f32_rounded_tie() {
    let at = base_time();
    let hash = blob("vec0-f32-rounded-tie");
    let exact_db = MetaDb::open_in_memory().unwrap();
    let mut vec_db = MetaDb::open_in_memory().unwrap();
    install_vec0_standin(&mut vec_db);

    for db in [&exact_db, &vec_db] {
        db.record_blob_at(&hash, 1, at).unwrap();
        for id in ["a", "z", "orthogonal"] {
            db.create_entity_at(
                NewEntityInput::new(EntityKind::File, file_meta(at))
                    .with_id(id)
                    .with_blob_hash(hash.clone()),
                at,
            )
            .unwrap();
        }
        let mut z = vec![0.0f32; VEC0_DIMENSION];
        z[0] = 1.0;
        let mut a = vec![0.0f32; VEC0_DIMENSION];
        a[0] = 1.0;
        a[1] = 0.0002;
        let mut orthogonal = vec![0.0f32; VEC0_DIMENSION];
        orthogonal[1] = 1.0;
        db.store_embedding_at("z", "external-model", &z, at)
            .unwrap();
        db.store_embedding_at("a", "external-model", &a, at)
            .unwrap();
        db.store_embedding_at("orthogonal", "external-model", &orthogonal, at)
            .unwrap();
    }

    let mut query = vec![0.0f32; VEC0_DIMENSION];
    query[0] = 1.0;

    // "z" and "a" both round to an f32 cosine score of 1.0, so exact search
    // breaks the tie by entity_id and returns "a". Production vec0 reports L2
    // distances 0 and ~0.0002; the candidate window must expand past the
    // 0.0002 distance instead of truncating at a fixed absolute epsilon.
    let exact = exact_db.search_vector(&query, Some(1)).unwrap();
    let vec = vec_db.search_vector(&query, Some(1)).unwrap();
    assert_eq!(vec.backend, VecBackend::SqliteVec);
    let exact_ids: Vec<&str> = exact
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    let vec_ids: Vec<&str> = vec
        .results
        .iter()
        .map(|hit| hit.entity_id.as_str())
        .collect();
    assert_eq!(exact_ids, vec!["a"]);
    assert_eq!(vec_ids, exact_ids);
}

#[test]
fn sqlite_vec_extension_validation_and_warning_fallback() {
    let plain = MetaDb::open_in_memory().unwrap();
    assert_eq!(plain.vec_backend(), VecBackend::ExactCosine);
    assert!(plain.extension_warning().is_none());

    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();

    // Missing path rejected.
    let missing = dir.path().join("missing.so");
    assert!(matches!(
        validate_sqlite_vec_extension_path(&missing).unwrap_err(),
        DbError::UnsafeExtension(_)
    ));

    // Directory rejected.
    let directory = dir.path().join("directory.so");
    fs::create_dir(&directory).unwrap();
    assert!(validate_sqlite_vec_extension_path(&directory).is_err());

    // Safe 0600 regular file in a 0700 directory accepted.
    let safe = dir.path().join("safe.so");
    fs::write(&safe, b"not-a-real-shared-object").unwrap();
    fs::set_permissions(&safe, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(validate_sqlite_vec_extension_path(&safe).is_ok());

    // Group-writable and world-writable files rejected.
    let group_writable = dir.path().join("group-writable.so");
    fs::write(&group_writable, b"x").unwrap();
    fs::set_permissions(&group_writable, fs::Permissions::from_mode(0o660)).unwrap();
    assert!(validate_sqlite_vec_extension_path(&group_writable).is_err());

    let world_writable = dir.path().join("world-writable.so");
    fs::write(&world_writable, b"x").unwrap();
    fs::set_permissions(&world_writable, fs::Permissions::from_mode(0o602)).unwrap();
    assert!(validate_sqlite_vec_extension_path(&world_writable).is_err());

    // Symlink to a safe file is rejected because it is not a regular file.
    let symlink_path = dir.path().join("link.so");
    symlink(&safe, &symlink_path).unwrap();
    assert!(validate_sqlite_vec_extension_path(&symlink_path).is_err());

    // Group/world-writable parent directory rejected even if file is 0600.
    let loose_dir = dir.path().join("loose");
    fs::create_dir(&loose_dir).unwrap();
    fs::set_permissions(&loose_dir, fs::Permissions::from_mode(0o777)).unwrap();
    let loose_file = loose_dir.join("vec.so");
    fs::write(&loose_file, b"x").unwrap();
    fs::set_permissions(&loose_file, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(validate_sqlite_vec_extension_path(&loose_file).is_err());

    // Opening with an unsafe/missing path falls back with a recorded warning
    // and a fully usable database.
    let db_path = dir.path().join("database.sqlite");
    let fallback = MetaDb::open_with_vec_extension(&db_path, Some(&missing)).unwrap();
    assert_eq!(fallback.vec_backend(), VecBackend::ExactCosine);
    assert!(fallback.extension_warning().is_some());
    assert_eq!(fallback.schema_version().unwrap(), 1);
    assert_eq!(
        fallback.search_semantics("anything", None).unwrap().limit,
        50
    );

    // Opening with a safe regular file that is not a loadable extension logs
    // a warning and falls back without blocking service.
    let load_failure = MetaDb::open_with_vec_extension(&db_path, Some(&safe)).unwrap();
    assert_eq!(load_failure.vec_backend(), VecBackend::ExactCosine);
    assert!(load_failure.extension_warning().is_some());
    assert_eq!(load_failure.schema_version().unwrap(), 1);

    // Directory, unsafe-parent and in-memory paths all fall back cleanly.
    let dir_fallback =
        MetaDb::open_with_vec_extension(dir.path().join("second.sqlite"), Some(&directory))
            .unwrap();
    assert_eq!(dir_fallback.vec_backend(), VecBackend::ExactCosine);
    assert!(dir_fallback.extension_warning().is_some());

    let loose_fallback = MetaDb::open_in_memory_with_vec_extension(Some(&loose_file)).unwrap();
    assert_eq!(loose_fallback.vec_backend(), VecBackend::ExactCosine);
    assert!(loose_fallback.extension_warning().is_some());

    // Empty configured path is treated as unconfigured (no warning).
    let empty = MetaDb::open_in_memory_with_vec_extension(Some(Path::new(""))).unwrap();
    assert_eq!(empty.vec_backend(), VecBackend::ExactCosine);
    assert!(empty.extension_warning().is_none());
}

#[test]
fn timestamps_are_rfc3339_utc_with_nanoseconds() {
    let db = MetaDb::open_in_memory().unwrap();
    let at = Utc.with_ymd_and_hms(2026, 12, 26, 12, 34, 56).unwrap()
        + Duration::nanoseconds(123_456_789);
    db.create_tree_at("ts-tree", at).unwrap();
    let hash = blob("timestamp");
    let blob_record = db.record_blob_at(&hash, 4, at).unwrap();
    assert_eq!(blob_record.created_at, at);
    assert_eq!(blob_record.verified_at, at);
    let entity = db
        .create_entity_at(
            NewEntityInput::new(EntityKind::File, file_meta(at)).with_blob_hash(hash.clone()),
            at,
        )
        .unwrap();
    assert_eq!(entity.meta.mtime, "2026-12-26T12:34:56.123456789Z");
    db.set_tree_entry_at("ts-tree", "file.txt", Some(&entity.id), at)
        .unwrap();
    db.ingest_batch_at(
        &[IngestBatchItem {
            tree_name: "ts-tree".to_string(),
            virtual_path: "batch.txt".to_string(),
            kind: EntityKind::File,
            blob_hash: Some(hash.clone()),
            blob_size: Some(4),
            meta_json: file_meta(at),
            source_id: Some("src".to_string()),
            rel_path: Some("batch.txt".to_string()),
            clue: Some(IngestClueInput {
                source_host: "local".to_string(),
                orig_path: "/batch.txt".to_string(),
                mtime: at,
            }),
        }],
        at,
    )
    .unwrap();
    db.upsert_ai_semantic_at(
        &AiSemanticInput {
            entity_id: entity.id.clone(),
            description: Some("time".to_string()),
            tags_json: None,
            status: AiSemanticStatus::Pending,
            model: None,
        },
        at,
    )
    .unwrap();
    db.store_embedding_at(&entity.id, "external-model", &test_vec(3, 1.0), at)
        .unwrap();
    db.upsert_mirror_state_at(
        &MirrorStateInput {
            source_id: "src".to_string(),
            rel_path: "direct.txt".to_string(),
            size: 4,
            mtime: at,
            blob_hash: hash,
        },
        at,
    )
    .unwrap();

    let checks = [
        "SELECT applied_at FROM schema_migrations LIMIT 1",
        "SELECT created_at FROM trees LIMIT 1",
        "SELECT created_at FROM blobs LIMIT 1",
        "SELECT verified_at FROM blobs LIMIT 1",
        "SELECT created_at FROM entities LIMIT 1",
        "SELECT updated_at FROM entities LIMIT 1",
        "SELECT created_at FROM entity_versions LIMIT 1",
        "SELECT updated_at FROM tree_entries LIMIT 1",
        "SELECT mtime FROM ingest_clues LIMIT 1",
        "SELECT ingested_at FROM ingest_clues LIMIT 1",
        "SELECT mtime FROM mirror_state LIMIT 1",
        "SELECT updated_at FROM mirror_state LIMIT 1",
        "SELECT updated_at FROM ai_semantics LIMIT 1",
        "SELECT updated_at FROM ai_semantics_embeddings LIMIT 1",
    ];
    let values = db
        .with_raw_connection(|conn| {
            let mut values = Vec::new();
            for sql in checks {
                values.push(conn.query_row(sql, [], |row| row.get::<_, String>(0))?);
            }
            Ok(values)
        })
        .unwrap();
    for value in values {
        assert_utc_nanos_text(&value);
    }
}

#[test]
fn entity_update_replace_and_versions() {
    let db = MetaDb::open_in_memory().unwrap();
    let t0 = base_time();
    let t1 = t0 + Duration::seconds(10);
    let t2 = t0 + Duration::seconds(20);
    db.create_tree_at("replace-tree", t0).unwrap();
    let hash1 = blob("replace-one");
    let hash2 = blob("replace-two");
    db.record_blob_at(&hash1, b"replace-one".len() as u64, t0)
        .unwrap();
    let entity = db
        .create_entity_at(
            NewEntityInput::new(EntityKind::File, file_meta(t0))
                .with_id("replace-entity")
                .with_blob_hash(hash1.clone()),
            t0,
        )
        .unwrap();
    assert_eq!(db.list_entity_versions(&entity.id).unwrap().len(), 1);
    db.set_tree_entry_at("replace-tree", "r.txt", Some(&entity.id), t0)
        .unwrap();

    // Updating metadata validates meta_json and preserves the blob hash.
    let updated_meta =
        serde_json::json!({"mtime": t1.to_rfc3339(), "mode": 0o600, "uid": 42}).to_string();
    let updated = db
        .update_entity_meta_at(&entity.id, &updated_meta, t1)
        .unwrap();
    assert_eq!(updated.meta.mode, 0o600);
    assert_eq!(updated.meta.uid, Some(42));
    assert_eq!(updated.updated_at, t1);
    assert_eq!(updated.blob_hash, Some(hash1.clone()));

    // Invalid metadata updates are rejected without changing the row.
    let error = db
        .update_entity_meta_at(&entity.id, r#"{"mtime":"bad","mode":420}"#, t2)
        .unwrap_err();
    assert!(matches!(error, DbError::Core(_)));
    assert_eq!(db.get_entity(&entity.id).unwrap().unwrap().updated_at, t1);
    assert!(matches!(
        db.update_entity_meta_at("missing-entity", &updated_meta, t2)
            .unwrap_err(),
        DbError::NotFound(_)
    ));

    // Replacing the blob appends version 2 and updates the blob row.
    let version2 = db
        .replace_entity_blob_at(&entity.id, &hash2, 12, &updated_meta, t2)
        .unwrap();
    assert_eq!(version2.version, 2);
    assert_eq!(version2.blob_hash, hash2);
    assert_eq!(version2.created_at, t2);
    let versions = db.list_entity_versions(&entity.id).unwrap();
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[0].version, 1);
    assert_eq!(versions[0].blob_hash, hash1);
    assert_eq!(versions[1], version2);
    let after = db.get_entity(&entity.id).unwrap().unwrap();
    assert_eq!(after.blob_hash, Some(hash2.clone()));
    assert_eq!(after.updated_at, t2);
    assert!(db.get_blob(&hash2).unwrap().is_some());
    let entry = db.get_tree_entry("replace-tree", "r.txt").unwrap().unwrap();
    assert_eq!(entry.updated_at, t2);

    // Non-file entities and missing entities are rejected.
    let symlink_entity = db
        .create_entity_at(
            NewEntityInput::new(EntityKind::Symlink, symlink_meta(t0, "x")),
            t0,
        )
        .unwrap();
    assert!(db
        .replace_entity_blob_at(&symlink_entity.id, &hash2, 12, &updated_meta, t2)
        .is_err());
    assert!(matches!(
        db.replace_entity_blob_at("missing-entity", &hash2, 12, &updated_meta, t2)
            .unwrap_err(),
        DbError::NotFound(_)
    ));

    // Both historical and current hashes are active.
    let active = db.active_blob_hashes().unwrap();
    assert!(active.contains(&hash1));
    assert!(active.contains(&hash2));
}

#[test]
fn mirror_state_direct_upsert_and_cleanup() {
    let db = MetaDb::open_in_memory().unwrap();
    let at = base_time();
    let hash = blob("mirror-direct");
    db.record_blob_at(&hash, 13, at).unwrap();
    let input = MirrorStateInput {
        source_id: "source-1".to_string(),
        rel_path: "dir/file.bin".to_string(),
        size: 13,
        mtime: at,
        blob_hash: hash.clone(),
    };
    let created = db.upsert_mirror_state_at(&input, at).unwrap();
    assert_eq!(
        created,
        db.get_mirror_state("source-1", "dir/file.bin")
            .unwrap()
            .unwrap()
    );
    assert!(db
        .is_mirror_unchanged("source-1", "dir/file.bin", 13, at)
        .unwrap());
    assert!(!db
        .is_mirror_unchanged("source-1", "dir/file.bin", 14, at)
        .unwrap());

    // Update mtime/size through upsert.
    let later = at + Duration::seconds(5);
    let mut updated = input.clone();
    updated.mtime = later;
    updated.size = 13;
    let record = db.upsert_mirror_state_at(&updated, later).unwrap();
    assert_eq!(record.mtime, later);
    assert_eq!(record.updated_at, later);
    assert_eq!(db.list_mirror_state("source-1").unwrap().len(), 1);

    // Missing blob rejected.
    let missing_hash = blob("mirror-missing");
    let mut bad = input.clone();
    bad.rel_path = "missing.bin".to_string();
    bad.blob_hash = missing_hash;
    assert!(matches!(
        db.upsert_mirror_state_at(&bad, later).unwrap_err(),
        DbError::NotFound(_)
    ));

    // Removing works.
    assert!(db.remove_mirror_state("source-1", "dir/file.bin").unwrap());
    assert!(!db.remove_mirror_state("source-1", "dir/file.bin").unwrap());
}
