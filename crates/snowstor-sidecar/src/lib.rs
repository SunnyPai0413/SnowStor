//! SnowStor v0.1 local SQLite sidecar (WAL + synchronous=FULL) for passive
//! ingestion cues and Phase 2+ semantic/async state hooks.
//!
//! The sidecar is strictly an external local index: it never modifies core
//! objects, never participates in digests, and never participates in GC.

pub mod db;
pub mod error;
pub mod model;

pub use db::{SidecarCancellationToken, SidecarDb, SqlitePragmaStatus};
pub use error::{SidecarError, SidecarResult};
pub use model::{
    CachedTreeLocation, CommittedObjectRecord, PassiveCueInput, PassiveCueRecord,
    SemanticStateRecord, SemanticStatus,
};
pub use rusqlite::InterruptHandle;

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use chrono::{TimeZone, Utc};
    use snowstor_core::{
        FsTree, FsTreeHeader, Sha256Hex, SnowPath, TreeCompression, TreeKey, SCHEMA_VERSION,
    };

    use super::*;

    fn snow_path(hex_char: char, name: &str) -> SnowPath {
        let digest = Sha256Hex::from_hex(&hex_char.to_string().repeat(64)).unwrap();
        SnowPath::new(digest, name).unwrap()
    }

    fn timestamp(second: u32) -> chrono::DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, second).unwrap()
    }

    fn tree(entries: &[(&str, &SnowPath)]) -> FsTree {
        let mut map = BTreeMap::new();
        for (virtual_path, snow_path) in entries {
            map.insert((*virtual_path).to_string(), (*snow_path).clone());
        }
        FsTree {
            header: FsTreeHeader {
                schema_version: SCHEMA_VERSION,
                id: "tree-id".to_string(),
                name: "tree-name".to_string(),
                parent_id: None,
                timestamp: timestamp(0),
                compression: TreeCompression::None,
            },
            entries: map,
        }
    }

    #[test]
    fn open_on_real_file_activates_wal_and_full_synchronous() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("nested").join("sidecar.sqlite");
        let db = SidecarDb::open(&db_path).unwrap();
        assert!(db_path.exists(), "database file should be created");

        let status = db.pragma_status().unwrap();
        assert_eq!(status.journal_mode, "wal");
        assert_eq!(status.synchronous, 2, "synchronous must be FULL (2)");

        // The handle is Clone-able and shares the same database.
        let cloned = db.clone();
        let status_cloned = cloned.pragma_status().unwrap();
        assert_eq!(status_cloned, status);

        // Reopening an existing database is idempotent.
        drop(db);
        let reopened = SidecarDb::open(&db_path).unwrap();
        let status_reopened = reopened.pragma_status().unwrap();
        assert_eq!(status_reopened.journal_mode, "wal");
        assert_eq!(status_reopened.synchronous, 2);

        // In-memory databases use the same schema and synchronous=FULL.
        let in_memory = SidecarDb::open_in_memory().unwrap();
        let memory_status = in_memory.pragma_status().unwrap();
        assert_eq!(memory_status.journal_mode, "memory");
        assert_eq!(memory_status.synchronous, 2);
    }

    #[test]
    fn records_and_queries_passive_cues_across_hosts_and_paths() {
        let db = SidecarDb::open_in_memory().unwrap();
        let shared = snow_path('1', "shared.bin");
        let other = snow_path('2', "other.bin");

        let first = PassiveCueInput {
            snow_path: shared.clone(),
            source_host: "host-a".to_string(),
            original_abs_path: "/data/photos/shared.bin".to_string(),
            mtime_min_ns: Some(1_000),
            mtime_max_ns: Some(2_000),
            uploaded_at: timestamp(1),
            total_bytes: 4_096,
        };
        let second = PassiveCueInput {
            snow_path: shared.clone(),
            source_host: "host-b".to_string(),
            original_abs_path: "/mnt/archive/shared.bin".to_string(),
            mtime_min_ns: None,
            mtime_max_ns: None,
            uploaded_at: timestamp(2),
            total_bytes: 4_096,
        };
        let third = PassiveCueInput {
            snow_path: other.clone(),
            source_host: "host-a".to_string(),
            original_abs_path: "/data/other.bin".to_string(),
            mtime_min_ns: Some(50),
            mtime_max_ns: Some(75),
            uploaded_at: timestamp(3),
            total_bytes: 8,
        };

        let first_id = db.record_passive_cue(&first).unwrap();
        let second_id = db.record_passive_cue(&second).unwrap();
        let third_id = db.record_passive_cue(&third).unwrap();
        assert!(first_id > 0);
        assert!(second_id > first_id);
        assert!(third_id > second_id);

        let shared_cues = db.list_passive_cues(&shared).unwrap();
        assert_eq!(shared_cues.len(), 2);
        assert_eq!(
            shared_cues[0],
            PassiveCueRecord {
                id: first_id,
                snow_path: shared.clone(),
                source_host: "host-a".to_string(),
                original_abs_path: "/data/photos/shared.bin".to_string(),
                mtime_min_ns: Some(1_000),
                mtime_max_ns: Some(2_000),
                uploaded_at: timestamp(1),
                total_bytes: 4_096,
            }
        );
        assert_eq!(
            shared_cues[1],
            PassiveCueRecord {
                id: second_id,
                snow_path: shared.clone(),
                source_host: "host-b".to_string(),
                original_abs_path: "/mnt/archive/shared.bin".to_string(),
                mtime_min_ns: None,
                mtime_max_ns: None,
                uploaded_at: timestamp(2),
                total_bytes: 4_096,
            }
        );

        let other_cues = db.list_passive_cues(&other).unwrap();
        assert_eq!(other_cues.len(), 1);
        assert_eq!(other_cues[0].id, third_id);
        assert_eq!(other_cues[0].source_host, "host-a");
        assert_eq!(other_cues[0].total_bytes, 8);

        let unknown = snow_path('3', "unknown.bin");
        assert!(db.list_passive_cues(&unknown).unwrap().is_empty());
    }

    #[test]
    fn committed_objects_upsert_and_list() {
        let db = SidecarDb::open_in_memory().unwrap();
        let alpha = snow_path('1', "alpha.bin");
        let beta = snow_path('2', "beta.bin");

        db.record_committed_object(&CommittedObjectRecord {
            snow_path: beta.clone(),
            name: "beta.bin".to_string(),
            total_bytes: 200,
            committed_at: timestamp(2),
        })
        .unwrap();
        db.record_committed_object(&CommittedObjectRecord {
            snow_path: alpha.clone(),
            name: "alpha.bin".to_string(),
            total_bytes: 100,
            committed_at: timestamp(1),
        })
        .unwrap();

        let listed = db.list_committed_objects().unwrap();
        assert_eq!(listed.len(), 2);
        // Ordered deterministically by snow_path: digest '1' before '2'.
        assert_eq!(listed[0].snow_path, alpha);
        assert_eq!(listed[0].name, "alpha.bin");
        assert_eq!(listed[0].total_bytes, 100);
        assert_eq!(listed[0].committed_at, timestamp(1));
        assert_eq!(listed[1].snow_path, beta);

        // Upsert the same snow_path: row count stays 2 and fields update.
        db.record_committed_object(&CommittedObjectRecord {
            snow_path: alpha.clone(),
            name: "alpha-renamed.bin".to_string(),
            total_bytes: 150,
            committed_at: timestamp(5),
        })
        .unwrap();

        let listed = db.list_committed_objects().unwrap();
        assert_eq!(listed.len(), 2);
        assert_eq!(
            listed[0],
            CommittedObjectRecord {
                snow_path: alpha,
                name: "alpha-renamed.bin".to_string(),
                total_bytes: 150,
                committed_at: timestamp(5),
            }
        );
        assert_eq!(listed[1].name, "beta.bin");
    }

    #[test]
    fn semantic_state_transitions_and_todo_queue_subtraction() {
        let db = SidecarDb::open_in_memory().unwrap();
        let a = snow_path('1', "a");
        let b = snow_path('2', "b");
        let c = snow_path('3', "c");
        let d = snow_path('4', "d");
        let e = snow_path('5', "e");
        let f = snow_path('6', "f");
        let gc = snow_path('9', "gc'd");

        // Exercise all four statuses as a transition on one object.
        let base = SemanticStateRecord {
            snow_path: a.clone(),
            status: SemanticStatus::Pending,
            description: Some("first".to_string()),
            tags_json: Some(r#"["one"]"#.to_string()),
            confidence: None,
            sample_cache_json: None,
            updated_at: timestamp(1),
        };
        db.upsert_semantic_state(&base).unwrap();
        let state = db.get_semantic_state(&a).unwrap().unwrap();
        assert_eq!(state.status, SemanticStatus::Pending);
        assert_eq!(state.description.as_deref(), Some("first"));

        for (status, second) in [
            (SemanticStatus::LowConfidence, 2),
            (SemanticStatus::Confirmed, 3),
            (SemanticStatus::Ignored, 4),
        ] {
            let updated = SemanticStateRecord {
                status,
                updated_at: timestamp(second),
                ..base.clone()
            };
            db.upsert_semantic_state(&updated).unwrap();
            let stored = db.get_semantic_state(&a).unwrap().unwrap();
            assert_eq!(stored.status, status);
            assert_eq!(stored.updated_at, timestamp(second));
            assert_eq!(stored.snow_path, a);
        }
        assert_eq!(
            db.get_semantic_state(&a).unwrap().unwrap().status,
            SemanticStatus::Ignored
        );

        // b stays pending (todo), c is low_confidence (todo), d is confirmed
        // (done), e is ignored (done), f has no state row (todo).
        db.upsert_semantic_state(&SemanticStateRecord {
            snow_path: b.clone(),
            status: SemanticStatus::Pending,
            description: Some("pending".to_string()),
            tags_json: Some(r#"["x","y"]"#.to_string()),
            confidence: Some(0.25),
            sample_cache_json: Some(r#"{"sample":true}"#.to_string()),
            updated_at: timestamp(5),
        })
        .unwrap();
        let stored_b = db.get_semantic_state(&b).unwrap().unwrap();
        assert_eq!(stored_b.status, SemanticStatus::Pending);
        assert_eq!(stored_b.tags_json.as_deref(), Some(r#"["x","y"]"#));
        assert_eq!(stored_b.confidence, Some(0.25));
        assert_eq!(
            stored_b.sample_cache_json.as_deref(),
            Some(r#"{"sample":true}"#)
        );

        db.upsert_semantic_state(&SemanticStateRecord {
            snow_path: c.clone(),
            status: SemanticStatus::LowConfidence,
            description: None,
            tags_json: None,
            confidence: Some(0.4),
            sample_cache_json: None,
            updated_at: timestamp(6),
        })
        .unwrap();
        db.upsert_semantic_state(&SemanticStateRecord {
            snow_path: d.clone(),
            status: SemanticStatus::Confirmed,
            description: None,
            tags_json: None,
            confidence: Some(0.99),
            sample_cache_json: None,
            updated_at: timestamp(7),
        })
        .unwrap();
        db.upsert_semantic_state(&SemanticStateRecord {
            snow_path: e.clone(),
            status: SemanticStatus::Ignored,
            description: None,
            tags_json: None,
            confidence: None,
            sample_cache_json: None,
            updated_at: timestamp(8),
        })
        .unwrap();
        // A pending row for an object no longer live (GC'd) must never appear.
        db.upsert_semantic_state(&SemanticStateRecord {
            snow_path: gc.clone(),
            status: SemanticStatus::Pending,
            description: None,
            tags_json: None,
            confidence: None,
            sample_cache_json: None,
            updated_at: timestamp(9),
        })
        .unwrap();

        assert!(db.get_semantic_state(&f).unwrap().is_none());

        let live: BTreeSet<SnowPath> = [a, b.clone(), c.clone(), d, e, f.clone()]
            .into_iter()
            .collect();
        let todo = db.compute_todo_queue(&live).unwrap();
        assert_eq!(todo, vec![b, c, f]);

        // GC'd objects are absent even if the sidecar still has a pending row.
        assert!(!todo.contains(&gc));
        // And an empty live set yields an empty todo queue.
        assert!(db.compute_todo_queue(&BTreeSet::new()).unwrap().is_empty());
    }

    #[test]
    fn cache_fs_tree_and_reverse_lookup_across_multiple_trees() {
        let db = SidecarDb::open_in_memory().unwrap();
        let shared = snow_path('1', "shared.bin");
        let other = snow_path('2', "other.bin");

        let tree_one = tree(&[("/a/shared.bin", &shared), ("/a/other.bin", &other)]);
        let (_, tree_one_key) = tree_one.serialize_persisted().unwrap();
        let tree_two = tree(&[("/b/shared.bin", &shared)]);
        let (_, tree_two_key) = tree_two.serialize_persisted().unwrap();

        assert_eq!(db.cache_fs_tree(&tree_one_key, &tree_one).unwrap(), 2);
        assert_eq!(db.cache_fs_tree(&tree_two_key, &tree_two).unwrap(), 1);

        let mut expected = vec![
            CachedTreeLocation {
                tree_key: tree_one_key.clone(),
                virtual_path: "/a/shared.bin".to_string(),
                snow_path: shared.clone(),
            },
            CachedTreeLocation {
                tree_key: tree_two_key.clone(),
                virtual_path: "/b/shared.bin".to_string(),
                snow_path: shared.clone(),
            },
        ];
        expected.sort_by(|left, right| {
            left.tree_key
                .as_str()
                .cmp(right.tree_key.as_str())
                .then_with(|| left.virtual_path.cmp(&right.virtual_path))
        });
        assert_eq!(db.lookup_trees_for_object(&shared).unwrap(), expected);

        let other_locations = db.lookup_trees_for_object(&other).unwrap();
        assert_eq!(
            other_locations,
            vec![CachedTreeLocation {
                tree_key: tree_one_key.clone(),
                virtual_path: "/a/other.bin".to_string(),
                snow_path: other.clone(),
            }]
        );

        // Re-caching the same tree_key atomically replaces its old rows.
        let replacement = tree(&[("/c/moved.bin", &shared)]);
        assert_eq!(db.cache_fs_tree(&tree_one_key, &replacement).unwrap(), 1);

        let mut expected_after = vec![
            CachedTreeLocation {
                tree_key: tree_one_key.clone(),
                virtual_path: "/c/moved.bin".to_string(),
                snow_path: shared.clone(),
            },
            CachedTreeLocation {
                tree_key: tree_two_key,
                virtual_path: "/b/shared.bin".to_string(),
                snow_path: shared.clone(),
            },
        ];
        expected_after.sort_by(|left, right| {
            left.tree_key
                .as_str()
                .cmp(right.tree_key.as_str())
                .then_with(|| left.virtual_path.cmp(&right.virtual_path))
        });
        assert_eq!(db.lookup_trees_for_object(&shared).unwrap(), expected_after);
        assert!(db.lookup_trees_for_object(&other).unwrap().is_empty());

        // An unknown snow path yields no locations.
        let unknown = snow_path('3', "unknown.bin");
        assert!(db.lookup_trees_for_object(&unknown).unwrap().is_empty());
    }

    #[test]
    fn cached_tree_helpers_track_empty_and_populated_trees() {
        let db = SidecarDb::open_in_memory().unwrap();
        let shared = snow_path('1', "shared.bin");
        let nonempty = tree(&[("/a/shared.bin", &shared)]);
        let (_, nonempty_key) = nonempty.serialize_persisted().unwrap();
        let empty = tree(&[]);
        let (_, empty_key) = empty.serialize_persisted().unwrap();
        assert_ne!(nonempty_key, empty_key);

        assert!(!db.has_cached_tree(&nonempty_key).unwrap());
        assert!(!db.has_cached_tree(&empty_key).unwrap());
        assert!(db.list_cached_tree_keys().unwrap().is_empty());

        assert_eq!(db.cache_fs_tree(&nonempty_key, &nonempty).unwrap(), 1);
        assert!(db.has_cached_tree(&nonempty_key).unwrap());
        assert!(!db.has_cached_tree(&empty_key).unwrap());

        // Caching an empty tree still records it as cached.
        assert_eq!(db.cache_fs_tree(&empty_key, &empty).unwrap(), 0);
        assert!(db.has_cached_tree(&empty_key).unwrap());

        let listed = db.list_cached_tree_keys().unwrap();
        let mut expected = vec![nonempty_key, empty_key];
        expected.sort_by(|left, right| left.as_str().cmp(right.as_str()));
        assert_eq!(listed, expected);
    }

    #[test]
    fn prune_tree_cache_except_removes_stale_keys_and_counts() {
        let db = SidecarDb::open_in_memory().unwrap();
        let shared = snow_path('1', "shared.bin");
        let tree_one = tree(&[("/a/shared.bin", &shared)]);
        let (_, key_one) = tree_one.serialize_persisted().unwrap();
        let tree_two = tree(&[("/b/shared.bin", &shared)]);
        let (_, key_two) = tree_two.serialize_persisted().unwrap();
        let tree_three = tree(&[]);
        let (_, key_three) = tree_three.serialize_persisted().unwrap();
        assert_ne!(key_one, key_two);
        assert_ne!(key_two, key_three);

        db.cache_fs_tree(&key_one, &tree_one).unwrap();
        db.cache_fs_tree(&key_two, &tree_two).unwrap();
        db.cache_fs_tree(&key_three, &tree_three).unwrap();

        let keep: BTreeSet<TreeKey> = [key_two.clone()].into_iter().collect();
        assert_eq!(db.prune_tree_cache_except(&keep).unwrap(), 2);
        assert!(!db.has_cached_tree(&key_one).unwrap());
        assert!(db.has_cached_tree(&key_two).unwrap());
        assert!(!db.has_cached_tree(&key_three).unwrap());
        assert_eq!(db.list_cached_tree_keys().unwrap(), vec![key_two.clone()]);
        let remaining = db.lookup_trees_for_object(&shared).unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].tree_key, key_two);

        // An empty keep set prunes every cached tree key from both tables.
        assert_eq!(db.prune_tree_cache_except(&BTreeSet::new()).unwrap(), 1);
        assert!(db.list_cached_tree_keys().unwrap().is_empty());
        assert!(db.lookup_trees_for_object(&shared).unwrap().is_empty());
        assert_eq!(db.prune_tree_cache_except(&BTreeSet::new()).unwrap(), 0);
    }

    #[test]
    fn remove_cached_trees_removes_only_existing_distinct_keys() {
        let db = SidecarDb::open_in_memory().unwrap();
        let shared = snow_path('1', "shared.bin");
        let tree_one = tree(&[("/a/shared.bin", &shared)]);
        let (_, key_one) = tree_one.serialize_persisted().unwrap();
        let tree_two = tree(&[("/b/shared.bin", &shared)]);
        let (_, key_two) = tree_two.serialize_persisted().unwrap();
        let tree_missing = tree(&[("/c/shared.bin", &shared)]);
        let (_, key_missing) = tree_missing.serialize_persisted().unwrap();
        assert_ne!(key_one, key_two);
        assert_ne!(key_one, key_missing);

        db.cache_fs_tree(&key_one, &tree_one).unwrap();
        db.cache_fs_tree(&key_two, &tree_two).unwrap();

        assert_eq!(
            db.remove_cached_trees(&[key_one.clone(), key_one.clone(), key_missing])
                .unwrap(),
            1
        );
        assert!(!db.has_cached_tree(&key_one).unwrap());
        assert!(db.has_cached_tree(&key_two).unwrap());
        let locations = db.lookup_trees_for_object(&shared).unwrap();
        assert_eq!(locations.len(), 1);
        assert_eq!(locations[0].tree_key, key_two);

        assert_eq!(
            db.remove_cached_trees(std::slice::from_ref(&key_two))
                .unwrap(),
            1
        );
        assert!(db.list_cached_tree_keys().unwrap().is_empty());
        assert_eq!(db.remove_cached_trees(&[key_two]).unwrap(), 0);
    }

    #[test]
    fn lookup_trees_for_object_in_filters_strictly_to_allowed_keys() {
        let db = SidecarDb::open_in_memory().unwrap();
        let shared = snow_path('1', "shared.bin");
        let tree_one = tree(&[("/a/shared.bin", &shared)]);
        let (_, key_one) = tree_one.serialize_persisted().unwrap();
        let tree_two = tree(&[("/b/shared.bin", &shared)]);
        let (_, key_two) = tree_two.serialize_persisted().unwrap();
        db.cache_fs_tree(&key_one, &tree_one).unwrap();
        db.cache_fs_tree(&key_two, &tree_two).unwrap();

        assert!(db
            .lookup_trees_for_object_in(&shared, &BTreeSet::new())
            .unwrap()
            .is_empty());

        let only_one: BTreeSet<TreeKey> = [key_one.clone()].into_iter().collect();
        let filtered = db.lookup_trees_for_object_in(&shared, &only_one).unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].tree_key, key_one);
        assert_eq!(filtered[0].virtual_path, "/a/shared.bin");

        let both: BTreeSet<TreeKey> = [key_one, key_two].into_iter().collect();
        let all = db.lookup_trees_for_object_in(&shared, &both).unwrap();
        assert_eq!(all.len(), 2);
    }

    #[test]
    fn semantic_status_strings_roundtrip_and_serde_matches_sql() {
        for (status, text) in [
            (SemanticStatus::Pending, "pending"),
            (SemanticStatus::LowConfidence, "low_confidence"),
            (SemanticStatus::Confirmed, "confirmed"),
            (SemanticStatus::Ignored, "ignored"),
        ] {
            assert_eq!(status.as_str(), text);
            assert_eq!(status.to_string(), text);
            assert_eq!(text.parse::<SemanticStatus>().unwrap(), status);
            let json = serde_json::to_string(&status).unwrap();
            assert_eq!(json, format!("\"{text}\""));
            assert_eq!(
                serde_json::from_str::<SemanticStatus>(&json).unwrap(),
                status
            );
        }
        assert!(
            SemanticStatus::Confirmed.is_processed(),
            "confirmed status is processed"
        );
        assert!(!SemanticStatus::Pending.is_processed());
        assert!(!SemanticStatus::LowConfidence.is_processed());
        assert!(SemanticStatus::Ignored.is_processed());
        assert!("bogus".parse::<SemanticStatus>().is_err());
    }

    #[test]
    fn tree_key_construct_roundtrip_for_cached_location() {
        let digest = Sha256Hex::from_bytes(b"cache-tree");
        let key = TreeKey::new(digest, TreeCompression::None);
        let location = CachedTreeLocation {
            tree_key: key.clone(),
            virtual_path: "/x".to_string(),
            snow_path: snow_path('7', "x"),
        };
        let json = serde_json::to_string(&location).unwrap();
        let decoded: CachedTreeLocation = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, location);
    }
}
