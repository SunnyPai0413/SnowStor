mod common;

use common::*;
use snowstor::{
    cosine_similarity, decode_embedding_f32_le, default_orphan_grace, encode_embedding_f32_le,
    normalize_embedding_f32, validate_embedding_vector, AiSemanticInput, AiSemanticStatus,
    BlobHash, EntityKind, IngestBatchItem, MetaDb, NewEntityInput, OpenMode, Store,
    VectorSearchHit, STORE_ID_FILE,
};
use std::fs;

fn create_file_entity(db: &MetaDb, hash: &BlobHash, id: Option<&str>) -> String {
    let mut input =
        NewEntityInput::new(EntityKind::File, file_meta(0o644)).with_blob_hash(hash.clone());
    if let Some(id) = id {
        input = input.with_id(id);
    }
    db.create_entity(input).unwrap().id
}

fn create_group_entity(db: &MetaDb, id: &str) {
    db.create_entity(NewEntityInput::new(EntityKind::Group, file_meta(0o755)).with_id(id))
        .unwrap();
}

fn l2_norm(values: &[f32]) -> f64 {
    values
        .iter()
        .map(|v| f64::from(*v) * f64::from(*v))
        .sum::<f64>()
        .sqrt()
}

fn ids_of(hits: &[VectorSearchHit]) -> Vec<&str> {
    hits.iter().map(|h| h.entity_id.as_str()).collect()
}

fn batch_item_in(tree: &str, vpath: &str, hash: &BlobHash, size: u64) -> IngestBatchItem {
    IngestBatchItem {
        tree_name: tree.to_string(),
        virtual_path: vpath.to_string(),
        kind: EntityKind::File,
        blob_hash: Some(hash.clone()),
        blob_size: Some(size),
        meta_json: file_meta(0o644),
        source_id: Some("src".to_string()),
        rel_path: Some(vpath.to_string()),
        clue: None,
    }
}

fn batch_item(vpath: &str, hash: &BlobHash, size: u64) -> IngestBatchItem {
    batch_item_in("ingest", vpath, hash, size)
}

fn vector_db(ids: &[&str], vectors: &[(&str, &[f32])]) -> MetaDb {
    let db = MetaDb::open_in_memory(None).unwrap();
    let blob = hash_of(b"vectors");
    db.ensure_blob(&blob, 1).unwrap();
    for id in ids {
        create_file_entity(&db, &blob, Some(id));
    }
    for (id, vector) in vectors {
        db.set_ai_embedding(id, "ext", vector).unwrap();
    }
    db
}

#[test]
fn pragmas_schema_v4_and_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested/catalog.sqlite");
    let db = MetaDb::initialize(&path, None).unwrap();
    assert_eq!(db.schema_version().unwrap(), 4);
    let history = db.applied_migrations().unwrap();
    assert_eq!((history.len(), history[0].version), (1, 4));
    assert!(history[0].applied_at.to_rfc3339().ends_with("+00:00"));
    let applied_at = history[0].applied_at;
    let status = db.pragma_status().unwrap();
    assert_eq!(status.journal_mode, "wal");
    assert_eq!(status.synchronous, 2, "synchronous must be FULL");
    assert!(status.foreign_keys);
    assert_eq!(status.busy_timeout, 5000);
    drop(db);

    // Re-initializing an up-to-date schema is idempotent.
    let again = MetaDb::initialize(&path, None).unwrap();
    assert_eq!(again.schema_version().unwrap(), 4);
    assert_eq!(
        again.applied_migrations().unwrap()[0].applied_at,
        applied_at
    );
    drop(again);

    let reopened = MetaDb::open_existing(&path, None).unwrap();
    assert_eq!(reopened.schema_version().unwrap(), 4);
    assert_eq!(
        reopened.applied_migrations().unwrap()[0].applied_at,
        applied_at
    );
    let status = reopened.pragma_status().unwrap();
    assert_eq!(status.journal_mode, "wal");
    assert_eq!(status.synchronous, 2);
    assert!(status.foreign_keys);
    assert_eq!(status.busy_timeout, 5000);
    drop(reopened);

    let readonly = MetaDb::open_readonly(&path, None).unwrap();
    assert_eq!(readonly.schema_version().unwrap(), 4);
    let ro_status = readonly.pragma_status().unwrap();
    assert_eq!(ro_status.journal_mode, "wal");
    assert_eq!(ro_status.synchronous, 2);
    assert!(ro_status.foreign_keys);
    drop(readonly);

    let memory = MetaDb::open_in_memory(None).unwrap();
    let ms = memory.pragma_status().unwrap();
    assert_eq!(
        (ms.journal_mode.as_str(), ms.synchronous, ms.foreign_keys),
        ("memory", 2, true)
    );
    assert_eq!(memory.schema_version().unwrap(), 4);
    assert_eq!(default_orphan_grace().num_seconds(), 604800);

    let conn = rusqlite::Connection::open(&path).unwrap();
    let tables: String = conn
        .query_row(
            "SELECT group_concat(name) FROM sqlite_master WHERE type = 'table'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    for required in [
        "schema_migrations",
        "store_meta",
        "blobs",
        "entities",
        "entity_versions",
        "entity_relations",
        "trees",
        "tree_entries",
        "recyclebin",
        "ingest_clues",
        "mirror_state",
        "ai_semantics",
        "ai_semantics_fts",
        "ai_semantics_embeddings",
    ] {
        assert!(
            tables.split(',').any(|n| n == required),
            "missing table {required}"
        );
    }
    let cols: String = conn
        .query_row(
            "SELECT group_concat(name) FROM pragma_table_info('trees')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cols, "id,name,created_at,sync_seq");
    let has_mirror_index: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_mirror_state_blob_hash'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(has_mirror_index, 1);
}

#[test]
fn schema_v1_v2_v3_migrate_to_v4_and_reject_outdated_reads() {
    for legacy in [1, 2, 3] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite");
        let db = MetaDb::initialize(&path, None).unwrap();
        db.create_tree("legacy").unwrap();
        let hash = hash_of(b"old");
        db.ingest_batch(&[batch_item_in("legacy", "a", &hash, 3)])
            .unwrap();
        let original = db.list_tree_entries("legacy", None).unwrap();
        if legacy == 3 {
            db.create_tree("incoming").unwrap();
            db.mount_tree_entry(
                "incoming",
                "snapshot",
                Some(&original[0].entity.as_ref().unwrap().id),
            )
            .unwrap();
        }
        drop(db);
        sql_exec(
            &path,
            "DROP TABLE entity_supplements;
            DROP TABLE business_tombstones;
            ALTER TABLE recyclebin DROP COLUMN removed_id;
            ALTER TABLE recyclebin DROP COLUMN removed_hash;
            ALTER TABLE recyclebin DROP COLUMN removed_version;
            ALTER TABLE entities DROP COLUMN peer_meta;
            ALTER TABLE entities DROP COLUMN peer_ai;
            ALTER TABLE entities DROP COLUMN peer_vector;
            ALTER TABLE entity_relations DROP COLUMN peer_label;
            DROP INDEX idx_blobs_sync_seq;
            ALTER TABLE blobs DROP COLUMN sync_seq;
            ALTER TABLE ingest_clues DROP COLUMN version;
            DROP INDEX idx_relations_sync_seq;
            DROP INDEX idx_inactive_relations;
            ALTER TABLE entity_relations DROP COLUMN active;
            ALTER TABLE entity_relations DROP COLUMN updated_at;
            ALTER TABLE entity_relations DROP COLUMN sync_seq;
            DELETE FROM schema_migrations;",
        );
        if legacy < 3 {
            sql_exec(&path, "DROP TABLE recyclebin;
         DROP INDEX idx_trees_sync_seq; DROP INDEX idx_entities_sync_seq; DROP INDEX idx_tree_entries_sync_seq;
         ALTER TABLE trees DROP COLUMN sync_seq;
         ALTER TABLE entities DROP COLUMN sync_seq;
         ALTER TABLE entities DROP COLUMN detached_at;
         ALTER TABLE tree_entries DROP COLUMN sync_seq;
         DELETE FROM store_meta WHERE key='sync_seq';
         DELETE FROM schema_migrations;");
        }
        if legacy == 1 {
            sql_exec(
                &path,
                "DROP TABLE store_meta; DROP INDEX idx_mirror_state_blob_hash;",
            );
        }
        sql_exec(&path,&format!("INSERT INTO schema_migrations(version,applied_at) VALUES ({legacy}, '2026-01-01T00:00:00Z')"));
        assert_err_contains(MetaDb::open_existing(&path, None), "outdated");
        assert_err_contains(MetaDb::open_readonly(&path, None), "outdated");

        let migrated = MetaDb::initialize(&path, None).unwrap();
        assert_eq!(migrated.schema_version().unwrap(), 4);
        let versions: Vec<u32> = migrated
            .applied_migrations()
            .unwrap()
            .into_iter()
            .map(|m| m.version)
            .collect();
        assert_eq!(versions, (legacy..=4).collect::<Vec<_>>());
        assert_eq!(
            migrated.list_tree_entries("legacy", None).unwrap(),
            original
        );
        let id = &original[0].entity.as_ref().unwrap().id;
        if legacy == 3 {
            let entries = migrated.list_tree_entries("incoming", None).unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].entity, original[0].entity);
            assert!(migrated.delete_tree("incoming").unwrap());
        }
        assert_eq!(
            migrated.list_entity_versions(id).unwrap()[0].blob_hash,
            hash
        );
        assert_eq!(
            migrated
                .get_mirror_state("src", "a")
                .unwrap()
                .unwrap()
                .blob_hash,
            hash
        );
        drop(migrated);

        let conn = rusqlite::Connection::open(&path).unwrap();
        let has_store_meta: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'store_meta'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(has_store_meta, 1);
        let has_idx: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_mirror_state_blob_hash'",
            [],
            |r| r.get(0),
        )
        .unwrap();
        assert_eq!(has_idx, 1);
        let seq:i64=conn.query_row("SELECT e.sync_seq+t.sync_seq+te.sync_seq FROM entities e JOIN tree_entries te ON e.id=te.entity_id JOIN trees t ON t.id=te.tree_id",[],|r|r.get(0)).unwrap();
        assert_eq!(seq == 0, legacy < 3);
    }
}

#[test]
fn future_schema_is_rejected_by_all_open_modes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("future.sqlite");
    let db = MetaDb::initialize(&path, None).unwrap();
    drop(db);
    sql_exec(
        &path,
        "INSERT INTO schema_migrations (version, applied_at) VALUES (99, '2026-01-01T00:00:00Z');",
    );
    for result in [
        MetaDb::initialize(&path, None),
        MetaDb::open_existing(&path, None),
        MetaDb::open_readonly(&path, None),
    ] {
        assert_err_contains(result, "newer than supported");
    }
}

#[test]
fn open_existing_and_readonly_never_create_missing_database() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("nested/missing.sqlite");
    assert_err_contains(
        MetaDb::open_existing(&missing, None),
        "database file not found",
    );
    assert!(!missing.exists());
    assert!(!dir.path().join("nested").exists());
    assert_err_contains(
        MetaDb::open_readonly(&missing, None),
        "database file not found",
    );
    assert!(!missing.exists());
    assert!(!dir.path().join("nested").exists());
}

#[test]
fn store_identity_binding_rejects_mismatch_and_missing_halves() {
    let tmp = tempfile::tempdir().unwrap();
    let data_root = tmp.path().join("data");
    let sqlite = data_root.join("snowstor.sqlite");
    let init = Store::open_paths(&data_root, &sqlite, None, OpenMode::Init).unwrap();
    let original_id = init.store_id.clone();
    drop(init);
    let id_file = data_root.join(STORE_ID_FILE);
    assert_eq!(fs::read_to_string(&id_file).unwrap().trim(), original_id);

    let existing = Store::open_paths(&data_root, &sqlite, None, OpenMode::Existing).unwrap();
    assert_eq!(existing.store_id, original_id);
    drop(existing);
    let readonly = Store::open_paths(&data_root, &sqlite, None, OpenMode::ReadOnly).unwrap();
    assert_eq!(readonly.store_id, original_id);
    drop(readonly);

    // Mismatched store_id between data_root and sqlite is rejected in every mode.
    let wrong_id = if original_id == "0".repeat(32) {
        "1".repeat(32)
    } else {
        "0".repeat(32)
    };
    fs::write(&id_file, format!("{wrong_id}\n")).unwrap();
    for mode in [OpenMode::Init, OpenMode::Existing, OpenMode::ReadOnly] {
        assert_err_contains(
            Store::open_paths(&data_root, &sqlite, None, mode),
            "store identity mismatch",
        );
    }
    fs::write(&id_file, format!("{original_id}\n")).unwrap();

    // data_root id file missing while sqlite has store_id.
    fs::remove_file(&id_file).unwrap();
    for mode in [OpenMode::Init, OpenMode::Existing, OpenMode::ReadOnly] {
        assert_err_contains(
            Store::open_paths(&data_root, &sqlite, None, mode),
            "store identity mismatch",
        );
    }
    fs::write(&id_file, format!("{original_id}\n")).unwrap();

    // sqlite store_id missing while data_root has the id file.
    sql_exec(&sqlite, "DELETE FROM store_meta WHERE key = 'store_id';");
    for mode in [OpenMode::Existing, OpenMode::ReadOnly] {
        assert_err_contains(
            Store::open_paths(&data_root, &sqlite, None, mode),
            "store identity mismatch",
        );
    }

    // Both halves missing: non-Init modes refuse to initialize.
    fs::remove_file(&id_file).unwrap();
    assert_err_contains(
        Store::open_paths(&data_root, &sqlite, None, OpenMode::Existing),
        "store not initialized",
    );
    assert_err_contains(
        Store::open_paths(&data_root, &sqlite, None, OpenMode::ReadOnly),
        "store not initialized",
    );

    // Init generates and persists a fresh paired identity.
    let reinit = Store::open_paths(&data_root, &sqlite, None, OpenMode::Init).unwrap();
    let disk_id = fs::read_to_string(&id_file).unwrap().trim().to_string();
    assert_eq!(disk_id, reinit.store_id);
    assert_eq!(
        reinit.db.get_store_id().unwrap(),
        Some(reinit.store_id.clone())
    );
}

#[test]
fn store_init_recovers_disk_id_for_empty_database() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let sqlite = root.join("snowstor.sqlite");
    let disk_id = "a".repeat(32);
    fs::write(root.join(STORE_ID_FILE), format!("{disk_id}\n")).unwrap();

    let recovered = Store::open_paths(root, &sqlite, Some(3), OpenMode::Init).unwrap();
    assert_eq!(recovered.store_id, disk_id);
    assert_eq!(recovered.db.get_store_id().unwrap(), Some(disk_id.clone()));
    drop(recovered);
    let existing = Store::open_paths(root, &sqlite, Some(3), OpenMode::Existing).unwrap();
    assert_eq!(existing.store_id, disk_id);
}

#[test]
fn store_init_rejects_disk_id_for_nonempty_database() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let sqlite = root.join("snowstor.sqlite");
    let db = MetaDb::initialize(&sqlite, None).unwrap();
    db.create_tree("photos").unwrap();
    drop(db);
    let disk_id = "b".repeat(32);
    fs::write(root.join(STORE_ID_FILE), format!("{disk_id}\n")).unwrap();

    assert_err_contains(
        Store::open_paths(root, &sqlite, None, OpenMode::Init),
        "store identity mismatch",
    );
    let db = MetaDb::open_readonly(&sqlite, None).unwrap();
    assert_eq!(db.get_store_id().unwrap(), None);
    assert_eq!(
        fs::read_to_string(root.join(STORE_ID_FILE)).unwrap().trim(),
        disk_id
    );
}

#[test]
fn entities_meta_trees_versions_and_atomic_batch() {
    let db = MetaDb::open_in_memory(None).unwrap();
    let hash = hash_of(b"entity content");
    assert!(db.ensure_blob(&hash, 14).unwrap());
    assert!(!db.ensure_blob(&hash, 14).unwrap());
    assert_eq!(db.get_blob(&hash).unwrap().unwrap().size, 14);
    assert_err_contains(db.ensure_blob(&hash, 99), "size mismatch");
    let raw = r#"{"mtime":"2026-12-26T20:00:00.123456789+08:00","mode":420,"uid":1000,"gid":2000}"#;
    let file = db
        .create_entity(NewEntityInput::new(EntityKind::File, raw).with_blob_hash(hash.clone()))
        .unwrap();
    assert_eq!(file.meta.mtime, "2026-12-26T12:00:00.123456789Z");
    assert_eq!(
        (file.meta.mode, file.meta.uid, file.meta.gid),
        (420, Some(1000), Some(2000))
    );
    assert_eq!(db.list_entity_versions(&file.id).unwrap().len(), 1);
    for bad in [
        r#"{"mtime":"2026-12-26T00:00:00Z","mode":420,"xattr":{}}"#,
        r#"{"mtime":"2026-12-26T00:00:00Z","mode":420,"acl":[]}"#,
        r#"{"mtime":"2026-12-26T00:00:00Z","mode":420,"hardlink":"x"}"#,
        r#"{"mtime":"2026-12-26T00:00:00Z","mode":65536}"#,
        r#"{"mtime":"not-a-timestamp","mode":420}"#,
        r#"{"mode":420}"#,
    ] {
        assert!(
            db.create_entity(
                NewEntityInput::new(EntityKind::File, bad).with_blob_hash(hash.clone())
            )
            .is_err(),
            "bad metadata accepted: {bad}"
        );
    }
    assert_err_contains(
        db.create_entity(NewEntityInput::new(EntityKind::Symlink, file_meta(0o777))),
        "missing symlink target",
    );
    let symlink_entity = db
        .create_entity(NewEntityInput::new(
            EntityKind::Symlink,
            symlink_meta("../t.txt"),
        ))
        .unwrap();
    assert_eq!(
        symlink_entity.meta.symlink_target.as_deref(),
        Some("../t.txt")
    );
    assert_err_contains(
        db.create_entity(
            NewEntityInput::new(EntityKind::Symlink, symlink_meta("x"))
                .with_blob_hash(hash.clone()),
        ),
        "must not carry a blob_hash",
    );
    assert_err_contains(
        db.create_entity(
            NewEntityInput::new(EntityKind::File, symlink_meta("x")).with_blob_hash(hash.clone()),
        ),
        "unexpected symlink target",
    );
    let updated = db
        .update_entity_meta(&file.id, r#"{"mtime":"2026-12-26T00:00:00Z","mode":384}"#)
        .unwrap();
    assert_eq!(updated.meta.mode, 0o600);
    assert_eq!(
        db.list_entity_versions(&file.id).unwrap().len(),
        1,
        "metadata-only update must not append a version"
    );
    let hash2 = hash_of(b"entity v2 content");
    create_group_entity(&db, "no-content");
    for id in ["no-content", &symlink_entity.id] {
        assert_err_contains(
            db.replace_entity_blob(id, &hash2, 17, None),
            "must not carry a blob_hash",
        );
        assert!(db.list_entity_versions(id).unwrap().is_empty());
    }
    assert!(db.get_blob(&hash2).unwrap().is_none());
    let (v2, version) = db
        .replace_entity_blob(&file.id, &hash2, 17, Some(&file_meta(0o600)))
        .unwrap();
    assert_eq!(version, 2);
    assert_eq!(
        v2.blob_hash.as_ref().map(BlobHash::as_str),
        Some(hash2.as_str())
    );
    let versions = db.list_entity_versions(&file.id).unwrap();
    assert_eq!(
        versions.iter().map(|v| v.version).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(versions[0].blob_hash, hash);
    assert_eq!(versions[1].blob_hash, hash2);
    assert_eq!(
        db.get_entity(&file.id).unwrap().unwrap().blob_hash,
        Some(hash2)
    );

    let tree = db.create_tree("photos").unwrap();
    assert_eq!(tree.id, 1);
    assert_eq!(db.create_tree("v1").unwrap().id, 2);
    assert_err_contains(db.create_tree("photos"), "tree already exists");
    for bad in ["", "Bad", "bad/name", "../x", "-leading"] {
        assert_err_contains(db.create_tree(bad), "invalid tree name");
    }
    assert_eq!(db.get_tree_by_name("photos").unwrap().unwrap().id, tree.id);
    assert!(db.get_tree_by_name("missing").unwrap().is_none());
    assert_eq!(db.list_trees().unwrap().len(), 2);
    assert!(db.list_tree_entries("photos", None).unwrap().is_empty());
    let empty_entry = db.mount_tree_entry("photos", "empty/dir", None).unwrap();
    assert_eq!(empty_entry.tree_id, tree.id);
    assert!(empty_entry.entity_id.is_none());
    let entry = db
        .mount_tree_entry("photos", "dir/file.txt", Some(&file.id))
        .unwrap();
    assert_eq!(entry.tree_id, tree.id);
    assert_eq!(entry.entity_id.as_deref(), Some(file.id.as_str()));
    for bad in ["", "/abs", "a/", "a//b", "../a", "a/../b", "a\0b"] {
        assert_err_contains(
            db.mount_tree_entry("photos", bad, None),
            "invalid virtual path",
        );
    }
    assert_err_contains(
        db.mount_tree_entry("missing-tree", "x", None),
        "not found: tree missing-tree",
    );
    assert_err_contains(
        db.mount_tree_entry("photos", "missing-entity", Some("nope")),
        "not found: entity nope",
    );
    assert!(db.remove_tree_entry("photos", "empty/dir").unwrap());
    assert!(!db.remove_tree_entry("photos", "empty/dir").unwrap());
    assert!(db.get_entity(&file.id).unwrap().is_some());
    let joined = db.list_tree_entries("photos", Some("dir")).unwrap();
    assert_eq!(joined.len(), 1);
    assert_eq!(joined[0].virtual_path, "dir/file.txt");
    assert_eq!(
        joined[0].entity.as_ref().unwrap().id.as_str(),
        file.id.as_str()
    );
    let plan = db.load_tree_plan("photos", None).unwrap();
    assert_eq!(plan.tree_name, "photos");
    assert!(plan.entries.contains_key("dir/file.txt"));
    assert!(plan.entries.contains_key("dir"));

    db.create_tree("ingest").unwrap();
    let h1 = hash_of(b"batch one");
    let h2 = hash_of(b"batch two");
    let first = db.ingest_batch(&[batch_item("a.txt", &h1, 9)]).unwrap();
    assert_eq!(
        (
            first.blobs_created,
            first.entities_created,
            first.versions_appended,
            first.mirror_states_updated
        ),
        (1, 1, 1, 1)
    );
    assert!(first.affected_trees.contains("ingest"));
    let state = db.get_mirror_state("src", "a.txt").unwrap().unwrap();
    assert_eq!(state.blob_hash, h1);
    assert_eq!(state.size, 9);
    let first_entries = db.list_tree_entries("ingest", Some("a.txt")).unwrap();
    assert_eq!(first_entries.len(), 1);
    let first_id = first_entries[0].entity.as_ref().unwrap().id.clone();
    let second = db.ingest_batch(&[batch_item("a.txt", &h2, 9)]).unwrap();
    assert_eq!(
        (
            second.entities_updated,
            second.entities_created,
            second.versions_appended
        ),
        (1, 0, 1)
    );
    assert_eq!(db.list_entity_versions(&first_id).unwrap().len(), 2);
    let second_entries = db.list_tree_entries("ingest", Some("a.txt")).unwrap();
    assert_eq!(second_entries[0].entity.as_ref().unwrap().id, first_id);
    assert_eq!(
        second_entries[0]
            .entity
            .as_ref()
            .unwrap()
            .blob_hash
            .as_ref(),
        Some(&h2)
    );
    let good = hash_of(b"rolled back");
    let mut bad_item = batch_item("bad.txt", &h1, 9);
    bad_item.meta_json = r#"{"mtime":"bad","mode":420}"#.to_string();
    assert!(db
        .ingest_batch(&[batch_item("good.txt", &good, 10), bad_item])
        .is_err());
    assert!(db
        .list_tree_entries("ingest", Some("good.txt"))
        .unwrap()
        .is_empty());
    assert!(db.get_blob(&good).unwrap().is_none());
    assert_eq!(db.list_tree_entries("ingest", None).unwrap().len(), 1);
}

#[test]
fn relations_reject_cycles_atomically_and_fts_tracks_ai_semantics() {
    let db = MetaDb::open_in_memory(None).unwrap();
    for id in ["a", "b", "c", "d", "sem-a", "sem-b", "sem-c"] {
        create_group_entity(&db, id);
    }
    db.add_relation("a", "b", "contains").unwrap();
    db.add_relation("b", "c", "contains").unwrap();
    db.add_relation("c", "d", "contains").unwrap();
    assert_eq!(
        error_text(db.add_relation("a", "a", "self")),
        "entity relation cycle detected: a -> a"
    );
    assert_eq!(
        error_text(db.add_relation("d", "a", "cycle")),
        "entity relation cycle detected: d -> a"
    );
    let rel_b = db.list_relations("b").unwrap();
    assert_eq!(rel_b.len(), 2);
    assert!(rel_b
        .iter()
        .any(|r| r.parent_id == "a" && r.child_id == "b" && r.rel_name == "contains"));
    assert!(rel_b
        .iter()
        .any(|r| r.parent_id == "b" && r.child_id == "c"));
    db.add_relation("a", "b", "updated-label").unwrap();
    let rel_a = db.list_relations("a").unwrap();
    assert_eq!(rel_a.len(), 1);
    assert_eq!(rel_a[0].rel_name, "updated-label");
    db.add_relation("a", "c", "shortcut").unwrap();
    assert_eq!(db.list_relations("a").unwrap().len(), 2);
    assert!(db.remove_relation("b", "c").unwrap());
    assert!(!db.remove_relation("b", "c").unwrap());
    assert_err_contains(
        db.add_relation("d", "a", "still"),
        "entity relation cycle detected: d -> a",
    );
    assert!(!db
        .list_relations("d")
        .unwrap()
        .iter()
        .any(|r| r.parent_id == "d" && r.child_id == "a"));
    assert!(db.remove_relation("a", "c").unwrap());
    db.add_relation("d", "a", "now-allowed").unwrap();
    assert_eq!(db.list_relations("d").unwrap().len(), 2);

    let input = |id: &str, desc: &str, tags: &str, status: AiSemanticStatus| AiSemanticInput {
        entity_id: id.to_string(),
        description: Some(desc.to_string()),
        tags_json: Some(tags.to_string()),
        status,
        model: Some("sem-model".to_string()),
    };
    db.upsert_ai_semantics(input(
        "sem-a",
        "red apple fruit",
        r#"["fruit","red"]"#,
        AiSemanticStatus::Done,
    ))
    .unwrap();
    db.upsert_ai_semantics(input(
        "sem-b",
        "blue whale ocean",
        r#"["sea"]"#,
        AiSemanticStatus::Pending,
    ))
    .unwrap();
    db.upsert_ai_semantics(input(
        "sem-c",
        "green apple tree",
        r#"["plant"]"#,
        AiSemanticStatus::Ignored,
    ))
    .unwrap();
    let sem_a = db.get_ai_semantics("sem-a").unwrap().unwrap();
    assert_eq!(sem_a.status, AiSemanticStatus::Done);
    assert_eq!(sem_a.description.as_deref(), Some("red apple fruit"));
    assert_eq!(sem_a.tags_json.as_deref(), Some(r#"["fruit","red"]"#));
    let pending = db.list_ai_pending(None).unwrap();
    assert!(pending.iter().any(|e| e.id == "sem-b"));
    assert!(!pending.iter().any(|e| e.id == "sem-a" || e.id == "sem-c"));
    assert_eq!(db.list_ai_pending(Some(1)).unwrap().len(), 1);
    let result = db.search_semantics("apple", Some(10)).unwrap();
    assert_eq!(result.results.len(), 2);
    assert!(result.results.iter().any(|h| h.entity_id == "sem-a"));
    assert!(result.results.iter().any(|h| h.entity_id == "sem-c"));
    assert_eq!(db.search_semantics("apple", Some(0)).unwrap().limit, 1);
    assert_eq!(db.search_semantics("apple", Some(999)).unwrap().limit, 200);
    db.upsert_ai_semantics(input(
        "sem-a",
        "ripe banana",
        r#"["yellow"]"#,
        AiSemanticStatus::Done,
    ))
    .unwrap();
    let apple = db.search_semantics("apple", Some(10)).unwrap();
    assert_eq!(
        (apple.results.len(), apple.results[0].entity_id.as_str()),
        (1, "sem-c")
    );
    assert_eq!(
        db.search_semantics("banana", Some(10)).unwrap().results[0].entity_id,
        "sem-a"
    );
    let patched = db
        .patch_ai_semantics(
            "sem-c",
            Some("green apple tree updated".to_string()),
            None,
            None,
            Some("sem-model-2".to_string()),
        )
        .unwrap();
    assert_eq!(
        patched.description.as_deref(),
        Some("green apple tree updated")
    );
    assert_eq!(patched.tags_json.as_deref(), Some(r#"["plant"]"#));
    assert_eq!(patched.status, AiSemanticStatus::Ignored);
    assert_eq!(patched.model.as_deref(), Some("sem-model-2"));

    db.set_ai_embedding("sem-c", "ext", &[1.0, 2.0]).unwrap();
    assert!(db.get_ai_embedding("sem-c").unwrap().is_some());
    assert!(db.clear_ai_semantics("sem-c").unwrap());
    assert!(db.get_ai_embedding("sem-c").unwrap().is_none());
    assert!(db.get_ai_semantics("sem-c").unwrap().is_none());
    db.set_ai_embedding("sem-b", "ext", &[3.0, 4.0]).unwrap();
    assert!(db.clear_ai_semantics("sem-b").unwrap());
    assert!(db.get_ai_embedding("sem-b").unwrap().is_none());
    assert!(db
        .search_semantics("apple", Some(10))
        .unwrap()
        .results
        .is_empty());
    assert_err_contains(
        db.upsert_ai_semantics(input("missing", "x", "[]", AiSemanticStatus::Pending)),
        "not found: entity missing",
    );
}

#[test]
fn embedding_primitives_normalization_validation_and_tie_aware_ranking() {
    let normalized = normalize_embedding_f32(&[3.0, 4.0]).unwrap();
    assert!((normalized[0] - 0.6).abs() < 1e-6 && (normalized[1] - 0.8).abs() < 1e-6);
    assert!((l2_norm(&normalized) - 1.0).abs() < 1e-6);
    assert!((normalize_embedding_f32(&[-3.0, -4.0]).unwrap()[0] + 0.6).abs() < 1e-6);
    validate_embedding_vector(&[1.0, 2.0]).unwrap();
    assert_err_contains(normalize_embedding_f32(&[]), "must not be empty");
    assert_err_contains(
        normalize_embedding_f32(&[0.0, 0.0]),
        "non-zero finite L2 norm",
    );
    assert_err_contains(validate_embedding_vector(&[0.0, 0.0]), "non-zero");
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        assert_err_contains(normalize_embedding_f32(&[bad, 1.0]), "must be finite");
        assert_err_contains(encode_embedding_f32_le(&[bad]), "must be finite");
        assert_err_contains(validate_embedding_vector(&[bad]), "must be finite");
    }
    let values = [1.0f32, -2.5, 0.0];
    let bytes = encode_embedding_f32_le(&values).unwrap();
    assert_eq!(bytes.len(), 12);
    assert_eq!(&bytes[0..4], &1.0f32.to_le_bytes());
    assert_eq!(decode_embedding_f32_le(&bytes, 3).unwrap(), values);
    assert_err_contains(encode_embedding_f32_le(&[]), "must not be empty");
    assert_err_contains(
        decode_embedding_f32_le(&[1, 2, 3], 1),
        "does not match expected dimension",
    );
    assert_err_contains(
        decode_embedding_f32_le(&f32::NAN.to_le_bytes(), 1),
        "must be finite",
    );
    assert!((cosine_similarity(&[1.0, 0.0], &[1.0, 0.0]).unwrap() - 1.0).abs() < 1e-6);
    assert!((cosine_similarity(&[1.0, 0.0], &[-1.0, 0.0]).unwrap() + 1.0).abs() < 1e-6);
    assert_eq!(cosine_similarity(&[1.0, 0.0], &[0.0, 1.0]).unwrap(), 0.0);
    assert_err_contains(cosine_similarity(&[1.0, 0.0], &[1.0]), "equal dimension");
    assert_err_contains(
        cosine_similarity(&[0.0, 0.0], &[1.0, 0.0]),
        "non-zero finite L2 norms",
    );

    let db = vector_db(
        &["rank-b", "rank-a", "rank-d", "rank-c", "bad"],
        &[
            ("rank-b", &[2.0, 0.5, 0.0]),
            ("rank-a", &[5.0, 0.0, 0.0]),
            ("rank-d", &[0.0, 3.0, 0.0]),
            ("rank-c", &[-2.0, 0.0, 0.0]),
        ],
    );
    let stored = db.get_ai_embedding("rank-b").unwrap().unwrap();
    assert_eq!(stored.dim, 3);
    assert!((l2_norm(&stored.embedding) - 1.0).abs() < 1e-5);
    let result = db.vec_search(&[4.0, 1.0, 0.0], Some(10)).unwrap();
    assert_eq!(
        ids_of(&result.results),
        vec!["rank-b", "rank-a", "rank-d", "rank-c"]
    );
    assert!((result.results[0].score - 1.0).abs() < 1e-5);
    assert_eq!(result.results[0].embedding_model, "ext");
    for bad in [
        vec![],
        vec![0.0, 0.0, 0.0],
        vec![f32::NAN, 1.0, 0.0],
        vec![f32::INFINITY, 1.0, 0.0],
    ] {
        assert!(db.set_ai_embedding("bad", "m", &bad).is_err());
        assert!(db.vec_search(&bad, None).is_err());
    }
    assert!(db.get_ai_embedding("bad").unwrap().is_none());
    assert_err_contains(
        db.set_ai_embedding("missing", "m", &[1.0]),
        "not found: entity missing",
    );

    const TEST_DIM: usize = 384;
    let unit = |idx: usize, value: f32| {
        let mut v = vec![0.0f32; TEST_DIM];
        v[idx] = value;
        v
    };
    let vdb = vector_db(
        &["v-b", "v-a", "v-d", "v-c"],
        &[
            ("v-b", &{
                let mut v = unit(0, 2.0);
                v[1] = 0.5;
                v
            }),
            ("v-a", &unit(0, 5.0)),
            ("v-d", &unit(1, 3.0)),
            ("v-c", &unit(0, -2.0)),
        ],
    );
    let query_vec = {
        let mut v = unit(0, 4.0);
        v[1] = 1.0;
        v
    };
    let exact = vdb.vec_search(&query_vec, Some(10)).unwrap();
    assert_eq!(ids_of(&exact.results), vec!["v-b", "v-a", "v-d", "v-c"]);

    // Configured ai.embedding_dim enforces exact dimension match on both writes and queries.
    let dim_db = MetaDb::open_in_memory(Some(TEST_DIM)).unwrap();
    let blob = hash_of(b"dim-check");
    dim_db.ensure_blob(&blob, 1).unwrap();
    create_file_entity(&dim_db, &blob, Some("d1"));
    dim_db.set_ai_embedding("d1", "ext", &unit(0, 1.0)).unwrap();
    assert_err_contains(
        dim_db.set_ai_embedding("d1", "ext", &[1.0, 2.0]),
        "dimension mismatch",
    );
    assert_err_contains(
        dim_db.vec_search(&[1.0, 2.0], Some(5)),
        "dimension mismatch",
    );
    assert_eq!(
        dim_db.vec_search(&unit(0, 2.0), Some(5)).unwrap().results[0].entity_id,
        "d1"
    );
    let tdb = vector_db(
        &["tie-b", "tie-a", "tie-c", "best"],
        &[
            ("best", &unit(0, 3.0)),
            ("tie-a", &unit(1, 5.0)),
            ("tie-b", &unit(1, 5.0)),
            ("tie-c", &unit(1, 5.0)),
        ],
    );
    for limit in [1usize, 2, 3, 4] {
        let hit = tdb.vec_search(&unit(0, 2.0), Some(limit)).unwrap();
        assert_eq!(hit.limit, limit);
        assert_eq!(
            ids_of(&hit.results),
            ["best", "tie-a", "tie-b", "tie-c"][..limit]
        );
    }
}

#[test]
fn tree_topology_rejects_non_directory_ancestors_and_children() {
    let db = MetaDb::open_in_memory(None).unwrap();
    db.create_tree("main").unwrap();
    let blob = hash_of(b"topology");
    db.ensure_blob(&blob, 8).unwrap();
    let file_a = db
        .create_entity(
            NewEntityInput::new(EntityKind::File, file_meta(0o644))
                .with_blob_hash(blob.clone())
                .with_id("file-a"),
        )
        .unwrap()
        .id;
    let file_b = db
        .create_entity(
            NewEntityInput::new(EntityKind::File, file_meta(0o644))
                .with_blob_hash(blob.clone())
                .with_id("file-b"),
        )
        .unwrap()
        .id;
    let sym_s = db
        .create_entity(
            NewEntityInput::new(EntityKind::Symlink, symlink_meta("target")).with_id("sym-s"),
        )
        .unwrap()
        .id;
    let sym_t = db
        .create_entity(
            NewEntityInput::new(EntityKind::Symlink, symlink_meta("target")).with_id("sym-t"),
        )
        .unwrap()
        .id;
    let group_g = db
        .create_entity(NewEntityInput::new(EntityKind::Group, file_meta(0o755)).with_id("group-g"))
        .unwrap()
        .id;

    // Parent-first: file/symlink mounted before its child.
    db.mount_tree_entry("main", "a", Some(&file_a)).unwrap();
    assert_err_contains(db.mount_tree_entry("main", "a/b", None), "not a directory");
    db.mount_tree_entry("main", "s", Some(&sym_s)).unwrap();
    assert_err_contains(
        db.mount_tree_entry("main", "s/child", None),
        "not a directory",
    );

    // Child-first: children exist before mounting a file/symlink parent.
    db.mount_tree_entry("main", "c/d", None).unwrap();
    assert_err_contains(
        db.mount_tree_entry("main", "c", Some(&file_b)),
        "has child entries",
    );
    db.mount_tree_entry("main", "t/x", None).unwrap();
    assert_err_contains(
        db.mount_tree_entry("main", "t", Some(&sym_t)),
        "has child entries",
    );

    // A group ancestor is a valid directory.
    db.mount_tree_entry("main", "g", Some(&group_g)).unwrap();
    db.mount_tree_entry("main", "g/child", None).unwrap();

    let paths: Vec<String> = db
        .list_tree_entries("main", None)
        .unwrap()
        .into_iter()
        .map(|e| e.virtual_path)
        .collect();
    for rejected in ["a/b", "s/child", "c", "t"] {
        assert!(
            !paths.iter().any(|p| p == rejected),
            "rejected path {rejected} was persisted: {paths:?}"
        );
    }
    assert!(paths.iter().any(|p| p == "g/child"));

    // ingest_batch also enforces topology atomically.
    db.create_tree("batch").unwrap();
    let bh1 = hash_of(b"batch topo one");
    let bh2 = hash_of(b"batch topo two");
    let items = [
        batch_item_in("batch", "x", &bh1, 14),
        batch_item_in("batch", "x/y", &bh2, 14),
    ];
    assert_err_contains(db.ingest_batch(&items), "not a directory");
    assert!(db.list_tree_entries("batch", None).unwrap().is_empty());
    assert!(db.get_blob(&bh1).unwrap().is_none());
    assert!(db.get_blob(&bh2).unwrap().is_none());
}

#[test]
fn invalid_tree_name_injected_into_db_is_rejected_on_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bad-tree.sqlite");
    let db = MetaDb::initialize(&path, None).unwrap();
    drop(db);
    sql_exec(
        &path,
        "INSERT INTO trees (name, created_at) VALUES ('../escape', '2026-01-01T00:00:00Z');",
    );
    let db = MetaDb::open_existing(&path, None).unwrap();
    assert_err_contains(db.list_trees(), "invalid tree name");
    assert_err_contains(db.load_tree_plan("../escape", None), "invalid tree name");
    assert_err_contains(db.get_tree_by_name("../escape"), "invalid tree name");
}

#[test]
fn corrupt_zero_norm_and_wrong_dim_embeddings_are_skipped_by_vec_search() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("corrupt.sqlite");
    let db = MetaDb::initialize(&path, None).unwrap();
    let blob = hash_of(b"corrupt-vec");
    db.ensure_blob(&blob, 11).unwrap();
    for id in ["good", "zero", "wrongdim", "nan"] {
        create_file_entity(&db, &blob, Some(id));
    }
    db.set_ai_embedding("good", "ext", &[1.0, 0.0]).unwrap();
    let encode =
        |values: &[f32]| -> Vec<u8> { values.iter().flat_map(|v| v.to_le_bytes()).collect() };
    {
        let conn = rusqlite::Connection::open(&path).unwrap();
        let insert = |entity: &str, dim: i64, bytes: &[u8]| {
            conn.execute(
                "INSERT INTO ai_semantics_embeddings (entity_id, model, dim, embedding_f32, updated_at) \
                 VALUES (?1, 'ext', ?2, ?3, '2026-01-01T00:00:00Z')",
                rusqlite::params![entity, dim, bytes],
            )
            .unwrap();
        };
        insert("zero", 2, &encode(&[0.0, 0.0]));
        insert("wrongdim", 3, &encode(&[1.0, 0.0, 0.0]));
        insert("nan", 2, &encode(&[f32::NAN, 1.0]));
    }
    let hits = db.vec_search(&[1.0, 0.0], Some(10)).unwrap();
    assert_eq!(hits.limit, 10);
    assert_eq!(ids_of(&hits.results), vec!["good"]);
}

#[test]
fn orphan_gc_uses_detachment_time_not_creation_time() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("orphan.sqlite");
    let db = MetaDb::initialize(&db_path, None).unwrap();
    db.create_tree("main").unwrap();
    let blob = hash_of(b"ancient-file");
    db.ensure_blob(&blob, 12).unwrap();
    let old_file = create_file_entity(&db, &blob, Some("old-file"));
    let rel_parent = create_file_entity(&db, &blob, Some("rel-parent"));
    let rel_child = create_file_entity(&db, &blob, Some("rel-child"));
    db.mount_tree_entry("main", "old.txt", Some(&old_file))
        .unwrap();
    db.add_relation(&rel_parent, &rel_child, "contains")
        .unwrap();

    // Backdate created_at and updated_at to 30 days ago.
    sql_exec(
        &db_path,
        "UPDATE entities SET created_at = '2020-01-01T00:00:00Z', updated_at = '2020-01-01T00:00:00Z';",
    );

    // Detaching old-file from the tree and unlinking rel_parent->rel_child refreshes only detached_at.
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let state = || {
        conn.query_row(
            "SELECT group_concat(updated_at),sum(sync_seq) FROM entities",
            [],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
        )
        .unwrap()
    };
    let before = state();
    assert!(db.remove_tree_entry("main", "old.txt").unwrap());
    assert!(db.remove_relation(&rel_parent, &rel_child).unwrap());
    assert_eq!(state(), before);
    let now = chrono::Utc::now();
    let grace = chrono::Duration::days(7);
    let (total, eligible) = db.list_eligible_orphan_entities(grace, now).unwrap();
    assert_eq!(total, 3);
    assert!(
        eligible.is_empty(),
        "freshly detached old entities must be protected by orphan grace"
    );
    let immediate = db.prune_orphan_entities(grace, true).unwrap();
    assert_eq!(immediate.total_orphans, 3);
    assert_eq!(immediate.eligible_orphans, 0);
    assert_eq!(immediate.pruned_entities, 0);
    assert!(db.get_entity(&old_file).unwrap().is_some());

    let (total_after, eligible_after) = db
        .list_eligible_orphan_entities(grace, now + chrono::Duration::days(8))
        .unwrap();
    assert_eq!(total_after, 3);
    assert_eq!(eligible_after.len(), 3);

    // With detached_at actually past the grace window, prune removes them.
    sql_exec(
        &db_path,
        "UPDATE entities SET detached_at = '2020-01-01T00:00:00Z';",
    );
    let after_grace = db.prune_orphan_entities(grace, false).unwrap();
    assert_eq!(after_grace.total_orphans, 3);
    assert_eq!(after_grace.eligible_orphans, 3);
    assert_eq!(after_grace.pruned_entities, 3);
    assert!(db.get_entity(&old_file).unwrap().is_none());
    assert!(db.get_entity(&rel_parent).unwrap().is_none());
    assert!(db.get_entity(&rel_child).unwrap().is_none());

    // Overwriting an existing tree entry with a different entity also refreshes
    // detached_at of the replaced entity so its grace starts at detachment.
    let replaced = create_file_entity(&db, &blob, Some("replaced-old"));
    let replacement = create_file_entity(&db, &blob, Some("replacement-new"));
    db.mount_tree_entry("main", "slot.txt", Some(&replaced))
        .unwrap();
    sql_exec(
        &db_path,
        "UPDATE entities SET created_at = '2020-01-01T00:00:00Z', updated_at = '2020-01-01T00:00:00Z' WHERE id = 'replaced-old';",
    );
    db.mount_tree_entry("main", "slot.txt", Some(&replacement))
        .unwrap();
    let immediate_replace = db.prune_orphan_entities(grace, true).unwrap();
    assert_eq!(immediate_replace.total_orphans, 1);
    assert_eq!(immediate_replace.eligible_orphans, 0);
    assert!(db.get_entity(&replaced).unwrap().is_some());

    // Deleting a tree refreshes detached_at of entities detached by the cascade.
    db.create_tree("doomed-tree").unwrap();
    let tree_ent = create_file_entity(&db, &blob, Some("tree-ent"));
    db.mount_tree_entry("doomed-tree", "x.txt", Some(&tree_ent))
        .unwrap();
    sql_exec(
        &db_path,
        "UPDATE entities SET created_at = '2020-01-01T00:00:00Z', updated_at = '2020-01-01T00:00:00Z' WHERE id = 'tree-ent';",
    );
    assert!(db.delete_tree("doomed-tree").unwrap());
    assert!(!db.delete_tree("doomed-tree").unwrap());
    let (_, eligible_after_delete) = db
        .list_eligible_orphan_entities(grace, chrono::Utc::now())
        .unwrap();
    assert!(
        eligible_after_delete.is_empty(),
        "delete_tree must refresh entity detached_at"
    );
    assert!(db.get_entity(&tree_ent).unwrap().is_some());
}
