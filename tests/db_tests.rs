mod common;
use common::*;
use snowstor::{
    cosine_similarity, decode_embedding_f32_le, default_orphan_grace, encode_embedding_f32_le,
    normalize_embedding_f32, validate_sqlite_vec_extension_path, AiSemanticInput, AiSemanticStatus,
    BlobHash, EntityKind, IngestBatchItem, MetaDb, NewEntityInput, VecBackend, VectorSearchHit,
};
use std::fs;
use std::os::unix::fs::PermissionsExt;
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
fn batch_item(vpath: &str, hash: &BlobHash, size: u64) -> IngestBatchItem {
    IngestBatchItem {
        tree_name: "ingest".to_string(),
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
fn vector_db(ids: &[&str], vectors: &[(&str, &[f32])]) -> MetaDb {
    let db = MetaDb::open_in_memory().unwrap();
    let blob = hash_of(b"vectors");
    db.record_blob(&blob, 1).unwrap();
    for id in ids {
        create_file_entity(&db, &blob, Some(id));
    }
    for (id, vector) in vectors {
        db.store_embedding(id, "ext", vector).unwrap();
    }
    db
}
#[test]
fn pragmas_migrations_schema_and_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nested/catalog.sqlite");
    let db = MetaDb::open_unmigrated(&path).unwrap();
    assert_eq!(db.schema_version().unwrap(), 0);
    assert!(db.list_migrations().unwrap().is_empty());
    assert_eq!(db.migrate().unwrap(), 1);
    let history = db.list_migrations().unwrap();
    assert_eq!((history.len(), history[0].version), (1, 1));
    assert!(history[0].applied_at.to_rfc3339().ends_with("+00:00"));
    let applied_at = history[0].applied_at;
    assert_eq!(db.migrate().unwrap(), 1);
    assert_eq!(db.list_migrations().unwrap()[0].applied_at, applied_at);
    drop(db);
    let reopened = MetaDb::open(&path).unwrap();
    assert_eq!(reopened.schema_version().unwrap(), 1);
    assert_eq!(
        reopened.list_migrations().unwrap()[0].applied_at,
        applied_at
    );
    let status = reopened.pragma_status().unwrap();
    assert_eq!(status.journal_mode, "wal");
    assert_eq!(status.synchronous, 2, "synchronous must be FULL");
    assert!(status.foreign_keys);
    assert_eq!(status.busy_timeout, 5000);
    assert_eq!(reopened.vec_backend(), VecBackend::ExactCosine);
    assert!(reopened.extension_warning().is_none());
    let memory = MetaDb::open_in_memory().unwrap();
    let ms = memory.pragma_status().unwrap();
    assert_eq!(
        (ms.journal_mode.as_str(), ms.synchronous, ms.foreign_keys),
        ("memory", 2, true)
    );
    assert_eq!(memory.schema_version().unwrap(), 1);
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
    assert_eq!(cols, "id,name,created_at");
}
#[test]
fn entities_meta_trees_versions_and_atomic_batch() {
    let db = MetaDb::open_in_memory().unwrap();
    let hash = hash_of(b"entity content");
    assert_eq!(db.record_blob(&hash, 14).unwrap().size, 14);
    assert_err_contains(db.record_blob(&hash, 99), "size mismatch");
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
    let hash2 = hash_of(b"entity v2 content");
    let v2 = db
        .replace_entity_blob(&file.id, &hash2, 17, &file_meta(0o600))
        .unwrap();
    assert_eq!((v2.version, v2.blob_hash.as_str()), (2, hash2.as_str()));
    let versions = db.list_entity_versions(&file.id).unwrap();
    assert_eq!(
        versions.iter().map(|v| v.version).collect::<Vec<_>>(),
        vec![1, 2]
    );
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
    assert_eq!(db.ensure_tree("photos").unwrap().id, tree.id);
    assert!(db.list_tree_entries("photos").unwrap().is_empty());
    assert!(db
        .set_tree_entry("photos", "empty/dir", None)
        .unwrap()
        .entity_id
        .is_none());
    let entry = db
        .set_tree_entry("photos", "dir/file.txt", Some(&file.id))
        .unwrap();
    assert_eq!(entry.tree_id, tree.id);
    for bad in ["", "/abs", "a/", "a//b", "../a", "a/../b", "a\\b", "a\0b"] {
        assert_err_contains(
            db.set_tree_entry("photos", bad, None),
            "invalid virtual path",
        );
    }
    assert_err_contains(
        db.set_tree_entry("missing-tree", "x", None),
        "not found: tree missing-tree",
    );
    assert_err_contains(
        db.set_tree_entry("photos", "missing-entity", Some("nope")),
        "not found: entity nope",
    );
    assert!(db.remove_tree_entry("photos", "empty/dir").unwrap());
    assert!(!db.remove_tree_entry("photos", "empty/dir").unwrap());
    assert!(db.get_entity(&file.id).unwrap().is_some());
    let joined = db
        .list_resolved_tree_entries("photos", Some("dir"))
        .unwrap();
    assert_eq!(joined.len(), 1);
    assert_eq!(joined[0].virtual_path, "dir/file.txt");
    assert_eq!(
        joined[0].entity.as_ref().unwrap().id.as_str(),
        file.id.as_str()
    );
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
    assert_eq!(first.items[0].version, Some(1));
    let state = db.get_mirror_state("src", "a.txt").unwrap().unwrap();
    assert_eq!(state.blob_hash, h1);
    assert!(db
        .is_mirror_unchanged("src", "a.txt", 9, state.mtime)
        .unwrap());
    let first_id = first.items[0].entity_id.clone();
    let second = db.ingest_batch(&[batch_item("a.txt", &h2, 9)]).unwrap();
    assert_eq!(
        (
            second.entities_updated,
            second.entities_created,
            second.versions_appended
        ),
        (1, 0, 1)
    );
    assert_eq!(second.items[0].entity_id, first_id);
    assert_eq!(second.items[0].version, Some(2));
    assert_eq!(db.list_entity_versions(&first_id).unwrap().len(), 2);
    assert_eq!(
        db.get_tree_entry("ingest", "a.txt")
            .unwrap()
            .unwrap()
            .entity_id
            .as_deref(),
        Some(first_id.as_str())
    );
    let good = hash_of(b"rolled back");
    let entities_before = db.list_entities().unwrap().len();
    let mut bad_item = batch_item("bad.txt", &h1, 9);
    bad_item.meta_json = r#"{"mtime":"bad","mode":420}"#.to_string();
    assert!(db
        .ingest_batch(&[batch_item("good.txt", &good, 10), bad_item])
        .is_err());
    assert!(db.get_tree_entry("ingest", "good.txt").unwrap().is_none());
    assert!(db.get_blob(&good).unwrap().is_none());
    assert_eq!(db.list_entities().unwrap().len(), entities_before);
}
#[test]
fn relations_reject_cycles_atomically_and_fts_tracks_ai_semantics() {
    let db = MetaDb::open_in_memory().unwrap();
    for id in ["a", "b", "c", "d", "sem-a", "sem-b", "sem-c"] {
        create_group_entity(&db, id);
    }
    db.add_entity_relation("a", "b", "contains").unwrap();
    db.add_entity_relation("b", "c", "contains").unwrap();
    db.add_entity_relation("c", "d", "contains").unwrap();
    assert_eq!(
        error_text(db.add_entity_relation("a", "a", "self")),
        "entity relation cycle detected: a -> a"
    );
    assert_eq!(
        error_text(db.add_entity_relation("d", "a", "cycle")),
        "entity relation cycle detected: d -> a"
    );
    assert_eq!(db.list_all_entity_relations().unwrap().len(), 3);
    db.add_entity_relation("a", "b", "updated-label").unwrap();
    let all = db.list_all_entity_relations().unwrap();
    assert_eq!(all.len(), 3);
    assert!(all
        .iter()
        .any(|r| r.parent_id == "a" && r.child_id == "b" && r.rel_name == "updated-label"));
    db.add_entity_relation("a", "c", "shortcut").unwrap();
    assert!(db.remove_entity_relation("b", "c").unwrap());
    assert_err_contains(
        db.add_entity_relation("d", "a", "still"),
        "entity relation cycle detected: d -> a",
    );
    assert!(db.remove_entity_relation("a", "c").unwrap());
    db.add_entity_relation("d", "a", "now-allowed").unwrap();
    let input = |id: &str, desc: &str, tags: &str, status: AiSemanticStatus| AiSemanticInput {
        entity_id: id.to_string(),
        description: Some(desc.to_string()),
        tags_json: Some(tags.to_string()),
        status,
        model: Some("sem-model".to_string()),
    };
    db.upsert_ai_semantic(&input(
        "sem-a",
        "red apple fruit",
        r#"["fruit","red"]"#,
        AiSemanticStatus::Done,
    ))
    .unwrap();
    db.upsert_ai_semantic(&input(
        "sem-b",
        "blue whale ocean",
        r#"["sea"]"#,
        AiSemanticStatus::Pending,
    ))
    .unwrap();
    db.upsert_ai_semantic(&input(
        "sem-c",
        "green apple tree",
        r#"["plant"]"#,
        AiSemanticStatus::Ignored,
    ))
    .unwrap();
    assert_eq!(db.list_ai_semantics().unwrap().len(), 3);
    let pending = db.list_ai_pending().unwrap();
    assert_eq!((pending.len(), pending[0].entity_id.as_str()), (1, "sem-b"));
    let result = db.search_semantics("apple", Some(10)).unwrap();
    assert_eq!(result.results.len(), 2);
    assert!(result.results.iter().any(|h| h.entity_id == "sem-a"));
    assert!(result.results.iter().any(|h| h.entity_id == "sem-c"));
    assert_eq!(db.search_semantics("apple", Some(0)).unwrap().limit, 1);
    assert_eq!(db.search_semantics("apple", Some(999)).unwrap().limit, 200);
    db.upsert_ai_semantic(&input(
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
    db.store_embedding("sem-c", "ext", &[1.0, 2.0]).unwrap();
    assert!(db.get_embedding("sem-c").unwrap().is_some());
    assert!(db.delete_ai_semantic("sem-c").unwrap());
    assert!(db.get_embedding("sem-c").unwrap().is_none());
    db.store_embedding("sem-b", "ext", &[3.0, 4.0]).unwrap();
    assert!(db.delete_ai_semantic("sem-b").unwrap());
    assert!(db.get_embedding("sem-b").unwrap().is_none());
    assert!(db
        .search_semantics("apple", Some(10))
        .unwrap()
        .results
        .is_empty());
    assert_err_contains(
        db.upsert_ai_semantic(&input("missing", "x", "[]", AiSemanticStatus::Pending)),
        "not found: entity missing",
    );
}
#[test]
fn embedding_primitives_normalization_validation_and_tie_aware_ranking() {
    let normalized = normalize_embedding_f32(&[3.0, 4.0]).unwrap();
    assert!((normalized[0] - 0.6).abs() < 1e-6 && (normalized[1] - 0.8).abs() < 1e-6);
    assert!((l2_norm(&normalized) - 1.0).abs() < 1e-6);
    assert!((normalize_embedding_f32(&[-3.0, -4.0]).unwrap()[0] + 0.6).abs() < 1e-6);
    assert_err_contains(normalize_embedding_f32(&[]), "must not be empty");
    assert_err_contains(normalize_embedding_f32(&[0.0, 0.0]), "non-zero L2 norm");
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        assert_err_contains(normalize_embedding_f32(&[bad, 1.0]), "must be finite");
        assert_err_contains(encode_embedding_f32_le(&[bad]), "must be finite");
    }
    let values = [1.0f32, -2.5, 0.0];
    let bytes = encode_embedding_f32_le(&values).unwrap();
    assert_eq!(bytes.len(), 12);
    assert_eq!(&bytes[0..4], &1.0f32.to_le_bytes());
    assert_eq!(decode_embedding_f32_le(&bytes).unwrap(), values);
    assert_err_contains(encode_embedding_f32_le(&[]), "must not be empty");
    assert_err_contains(decode_embedding_f32_le(&[1, 2, 3]), "not a multiple of 4");
    assert_err_contains(
        decode_embedding_f32_le(&f32::NAN.to_le_bytes()),
        "must be finite",
    );
    assert!((cosine_similarity(&[1.0, 0.0], &[1.0, 0.0]) - 1.0).abs() < 1e-6);
    assert!((cosine_similarity(&[1.0, 0.0], &[-1.0, 0.0]) + 1.0).abs() < 1e-6);
    assert_eq!(cosine_similarity(&[1.0, 0.0], &[0.0, 1.0]), 0.0);
    assert_eq!(cosine_similarity(&[1.0, 0.0], &[1.0]), 0.0);
    let db = vector_db(
        &["rank-b", "rank-a", "rank-d", "rank-c", "bad"],
        &[
            ("rank-b", &[2.0, 0.5, 0.0]),
            ("rank-a", &[5.0, 0.0, 0.0]),
            ("rank-d", &[0.0, 3.0, 0.0]),
            ("rank-c", &[-2.0, 0.0, 0.0]),
        ],
    );
    let stored = db.get_embedding("rank-b").unwrap().unwrap();
    assert_eq!(stored.dim, 3);
    assert!((l2_norm(&stored.embedding) - 1.0).abs() < 1e-5);
    let result = db.search_vector(&[4.0, 1.0, 0.0], Some(10)).unwrap();
    assert_eq!(result.backend, VecBackend::ExactCosine);
    assert_eq!(
        ids_of(&result.results),
        vec!["rank-b", "rank-a", "rank-d", "rank-c"]
    );
    assert!((result.results[0].score - 1.0).abs() < 1e-5);
    for bad in [
        vec![],
        vec![0.0, 0.0, 0.0],
        vec![f32::NAN, 1.0, 0.0],
        vec![f32::INFINITY, 1.0, 0.0],
    ] {
        assert!(db.store_embedding("bad", "m", &bad).is_err());
        assert!(db.search_vector(&bad, None).is_err());
    }
    assert!(db.get_embedding("bad").unwrap().is_none());
    assert_err_contains(
        db.store_embedding("missing", "m", &[1.0]),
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
    let exact = vdb.search_vector(&query_vec, Some(10)).unwrap();
    assert_eq!(exact.backend, VecBackend::ExactCosine);
    // Normalized cosine order matches ascending L2 distance order, the
    // ordering contract vec0 uses; real sqlite-vec .so is unavailable locally.
    assert_eq!(ids_of(&exact.results), vec!["v-b", "v-a", "v-d", "v-c"]);

    // Configured ai.embedding_dim enforces exact dimension match on both writes and queries.
    let dim_db = MetaDb::open_in_memory_with_ai_config(None, Some(TEST_DIM)).unwrap();
    let blob = hash_of(b"dim-check");
    dim_db.record_blob(&blob, 1).unwrap();
    create_file_entity(&dim_db, &blob, Some("d1"));
    dim_db.store_embedding("d1", "ext", &unit(0, 1.0)).unwrap();
    assert_err_contains(
        dim_db.store_embedding("d1", "ext", &[1.0, 2.0]),
        "dimension mismatch",
    );
    assert_err_contains(
        dim_db.search_vector(&[1.0, 2.0], Some(5)),
        "dimension mismatch",
    );
    assert_eq!(
        dim_db
            .search_vector(&unit(0, 2.0), Some(5))
            .unwrap()
            .results[0]
            .entity_id,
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
        let hit = tdb.search_vector(&unit(0, 2.0), Some(limit)).unwrap();
        assert_eq!(hit.backend, VecBackend::ExactCosine);
        assert_eq!(
            ids_of(&hit.results),
            ["best", "tie-a", "tie-b", "tie-c"][..limit]
        );
    }
}
#[test]
fn extension_path_validation_warning_fallback_and_incompatible_vec0_table() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path();
    fs::set_permissions(base, fs::Permissions::from_mode(0o700)).unwrap();
    assert_err_contains(
        validate_sqlite_vec_extension_path(&base.join("missing.so")),
        "unsafe sqlite-vec extension path",
    );
    let fake = base.join("fake.so");
    fs::write(&fake, b"not an ELF shared object").unwrap();
    fs::set_permissions(&fake, fs::Permissions::from_mode(0o644)).unwrap();
    fs::set_permissions(&fake, fs::Permissions::from_mode(0o666)).unwrap();
    assert_err_contains(
        validate_sqlite_vec_extension_path(&fake),
        "group/world writable",
    );
    fs::set_permissions(&fake, fs::Permissions::from_mode(0o644)).unwrap();
    validate_sqlite_vec_extension_path(&fake).unwrap();
    fs::set_permissions(base, fs::Permissions::from_mode(0o777)).unwrap();
    let parent_err = error_text(validate_sqlite_vec_extension_path(&fake));
    assert!(parent_err.contains("parent") && parent_err.contains("group/world writable"));
    fs::set_permissions(base, fs::Permissions::from_mode(0o700)).unwrap();
    let db = MetaDb::open_with_vec_extension(
        base.join("catalog.sqlite"),
        Some(&base.join("missing.so")),
    )
    .unwrap();
    assert_eq!(db.vec_backend(), VecBackend::ExactCosine);
    assert!(db
        .extension_warning()
        .unwrap()
        .contains("sqlite-vec extension rejected"));
    let db2 = MetaDb::open_with_vec_extension(base.join("catalog2.sqlite"), Some(&fake)).unwrap();
    assert_eq!(db2.vec_backend(), VecBackend::ExactCosine);
    assert!(db2
        .extension_warning()
        .unwrap()
        .contains("failed to load sqlite-vec extension"));
    let blob = hash_of(b"fallback");
    db2.record_blob(&blob, 1).unwrap();
    create_file_entity(&db2, &blob, Some("e1"));
    db2.store_embedding("e1", "ext", &[3.0, 4.0]).unwrap();
    let search = db2.search_vector(&[6.0, 8.0], Some(5)).unwrap();
    assert_eq!(search.backend, VecBackend::ExactCosine);
    assert_eq!(search.results[0].entity_id, "e1");
    assert!(search.results[0].score > 0.999);
    // A pre-existing incompatible ai_semantics_vec table must never be used as
    // a vec0 index; without a real loaded extension the public contract stays
    // on exact cosine. Real sqlite-vec .so end-to-end loading is unavailable
    // locally and no test seam is injected into src, so setup_vec0's
    // pragma_table_list rejection of non-virtual tables is exercised only via
    // this fallback path (documented limitation).
    let incompatible = base.join("incompatible.sqlite");
    sql_exec(
        &incompatible,
        "CREATE TABLE ai_semantics_vec (entity_id TEXT PRIMARY KEY, embedding BLOB); \
         INSERT INTO ai_semantics_vec (entity_id, embedding) VALUES ('bogus', zeroblob(16));",
    );
    let with_fake = MetaDb::open_with_vec_extension(&incompatible, Some(&fake)).unwrap();
    assert_eq!(with_fake.vec_backend(), VecBackend::ExactCosine);
    assert!(with_fake.extension_warning().is_some());
    with_fake.record_blob(&blob, 1).unwrap();
    create_file_entity(&with_fake, &blob, Some("real"));
    with_fake
        .store_embedding("real", "ext", &[3.0, 4.0])
        .unwrap();
    let result = with_fake.search_vector(&[6.0, 8.0], Some(5)).unwrap();
    assert_eq!(
        (result.backend, result.results[0].entity_id.as_str()),
        (VecBackend::ExactCosine, "real")
    );
    let conn = rusqlite::Connection::open(&incompatible).unwrap();
    let (kind, bogus): (String, i64) = conn
        .query_row(
            "SELECT (SELECT type FROM sqlite_master WHERE name = 'ai_semantics_vec'), \
             (SELECT COUNT(*) FROM ai_semantics_vec WHERE entity_id = 'bogus')",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((kind.as_str(), bogus), ("table", 1));
    let plain = MetaDb::open(&incompatible).unwrap();
    assert_eq!(plain.vec_backend(), VecBackend::ExactCosine);
    assert!(plain.extension_warning().is_none());
    assert_err_contains(
        plain.rebuild_vec_index(Some(384)),
        "sqlite-vec backend is not active",
    );
}

#[test]
fn orphan_gc_uses_detachment_time_not_creation_time() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("orphan.sqlite");
    let db = MetaDb::open(&db_path).unwrap();
    db.create_tree("main").unwrap();
    let blob = hash_of(b"ancient-file");
    db.record_blob(&blob, 12).unwrap();
    let old_file = create_file_entity(&db, &blob, Some("old-file"));
    let rel_parent = create_file_entity(&db, &blob, Some("rel-parent"));
    let rel_child = create_file_entity(&db, &blob, Some("rel-child"));
    db.set_tree_entry("main", "old.txt", Some(&old_file))
        .unwrap();
    db.add_entity_relation(&rel_parent, &rel_child, "contains")
        .unwrap();

    // Backdate created_at and updated_at to 30 days ago.
    sql_exec(
        &db_path,
        "UPDATE entities SET created_at = '2020-01-01T00:00:00Z', updated_at = '2020-01-01T00:00:00Z';",
    );

    // Detaching old-file from the tree and unlinking rel_parent->rel_child refreshes updated_at.
    assert!(db.remove_tree_entry("main", "old.txt").unwrap());
    assert!(db.remove_entity_relation(&rel_parent, &rel_child).unwrap());
    assert_eq!(db.list_orphan_entities().unwrap().len(), 3);

    let now = chrono::Utc::now();
    let grace = chrono::Duration::days(7);
    let immediate = db.gc_orphan_entities(true, now, grace).unwrap();
    assert_eq!(immediate.total_orphans, 3);
    assert_eq!(
        immediate.eligible_orphans, 0,
        "freshly detached old entities must be protected by orphan grace"
    );
    assert_eq!(immediate.pruned_entities, 0);
    assert!(db.get_entity(&old_file).unwrap().is_some());

    let after_grace = db
        .gc_orphan_entities(true, now + chrono::Duration::days(8), grace)
        .unwrap();
    assert_eq!(after_grace.eligible_orphans, 3);
    assert_eq!(after_grace.pruned_entities, 3);
    assert!(db.get_entity(&old_file).unwrap().is_none());

    // Overwriting an existing tree entry with a different entity also refreshes
    // updated_at of the replaced entity so its grace starts at detachment.
    let replaced = create_file_entity(&db, &blob, Some("replaced-old"));
    let replacement = create_file_entity(&db, &blob, Some("replacement-new"));
    db.set_tree_entry("main", "slot.txt", Some(&replaced))
        .unwrap();
    sql_exec(
        &db_path,
        "UPDATE entities SET created_at = '2020-01-01T00:00:00Z', updated_at = '2020-01-01T00:00:00Z' WHERE id = 'replaced-old';",
    );
    db.set_tree_entry("main", "slot.txt", Some(&replacement))
        .unwrap();
    let immediate_replace = db
        .gc_orphan_entities(true, chrono::Utc::now(), grace)
        .unwrap();
    assert_eq!(immediate_replace.eligible_orphans, 0);
    assert!(db.get_entity(&replaced).unwrap().is_some());
}

#[test]
fn corrupt_embedding_row_logs_warning_instead_of_silent_drop() {
    #[derive(Clone)]
    struct LogBuf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for LogBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
        type Writer = LogBuf;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("corrupt.sqlite");
    let db = MetaDb::open(&db_path).unwrap();
    let blob = hash_of(b"corrupt-vec");
    db.record_blob(&blob, 11).unwrap();
    create_file_entity(&db, &blob, Some("good"));
    create_file_entity(&db, &blob, Some("corrupt"));
    db.store_embedding("good", "ext", &[1.0, 0.0]).unwrap();
    let nan_bytes = [f32::NAN.to_le_bytes(), 1.0f32.to_le_bytes()].concat();
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute(
        "INSERT INTO ai_semantics_embeddings (entity_id, model, dim, embedding_f32, updated_at)
         VALUES ('corrupt', 'ext', 2, ?1, '2026-01-01T00:00:00Z')",
        rusqlite::params![nan_bytes],
    )
    .unwrap();
    drop(conn);

    let capture = LogBuf(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(capture.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let hits = db.search_vector(&[1.0, 0.0], Some(5)).unwrap();
    assert_eq!(ids_of(&hits.results), vec!["good"]);
    let logs = String::from_utf8_lossy(&capture.0.lock().unwrap()).into_owned();
    assert!(
        logs.contains("skipping corrupt embedding row"),
        "expected warning log for corrupt embedding row, got: {logs}"
    );
}
