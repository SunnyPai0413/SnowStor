use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use chrono::{DateTime, Duration, TimeZone, Utc};
use futures::{stream, StreamExt};
use snowstor_core::{
    BlobKey, ConditionalWriteMode, ContentEntry, CoreError, FlakeConfig, FsTree, FsTreeHeader,
    GcConfig, Manifest, NodeMetadata, Sha256Hex, SnowFlake, SnowPath, TreeCompression,
    ACTIVE_FLAKE_KEY, SCHEMA_VERSION,
};
use snowstor_storage::{
    BoxFuture, ByteStream, GcOptions, GetObjectResponse, GetObjectStreamResponse,
    HeadObjectResponse, MemoryObjectStore, ObjectStore, ObjectSummary, PutCondition,
    PutObjectRequest, PutObjectResponse, PutObjectStreamRequest, S3Capabilities, SnowStore,
    StorageError, StorageResult, BLOBS_PREFIX, FLAKE_HISTORY_PREFIX, UPLOADS_PREFIX,
};

#[derive(Clone)]
struct TestClock {
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl TestClock {
    fn new(ts: DateTime<Utc>) -> Self {
        Self {
            now: Arc::new(Mutex::new(ts)),
        }
    }

    fn clock(&self) -> Arc<dyn Fn() -> DateTime<Utc> + Send + Sync> {
        let now = Arc::clone(&self.now);
        Arc::new(move || *now.lock().expect("clock lock poisoned"))
    }

    fn advance_secs(&self, secs: i64) {
        let mut guard = self.now.lock().expect("clock lock poisoned");
        *guard += Duration::seconds(secs);
    }
}

fn base_time() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 0).unwrap()
}

struct TestEnv {
    memory: MemoryObjectStore,
    store: SnowStore,
    clock: TestClock,
}

impl TestEnv {
    fn new(grace_secs: u64, retention: usize, mode: ConditionalWriteMode) -> Self {
        let clock = TestClock::new(base_time());
        let memory = MemoryObjectStore::new().with_clock(clock.clock());
        Self::from_memory(memory, clock, grace_secs, retention, mode)
    }

    fn from_memory(
        memory: MemoryObjectStore,
        clock: TestClock,
        grace_secs: u64,
        retention: usize,
        mode: ConditionalWriteMode,
    ) -> Self {
        let store = SnowStore::new_with_clock(
            Arc::new(memory.clone()),
            GcConfig {
                grace_period_secs: grace_secs,
            },
            FlakeConfig {
                history_retention: retention,
            },
            mode,
            clock.clock(),
        );
        Self {
            memory,
            store,
            clock,
        }
    }
}

fn metadata() -> NodeMetadata {
    NodeMetadata {
        uid: 1000,
        gid: 1000,
        mode: 0o644,
        mtime_ns: 1_700_000_000_000_000_000,
        atime_ns: None,
        xattr: BTreeMap::new(),
        acl: Vec::new(),
    }
}

fn manifest_with_blob(name: &str, blob_key: &BlobKey, size: u64) -> Manifest {
    let mut contents = BTreeMap::new();
    contents.insert(
        "file.bin".to_string(),
        ContentEntry::File {
            blob: blob_key.clone(),
            size,
            metadata: metadata(),
        },
    );
    Manifest {
        schema_version: SCHEMA_VERSION,
        name: name.to_string(),
        contents,
        references: BTreeMap::new(),
        metadata: metadata(),
    }
}

fn manifest_with_refs(name: &str, refs: &[(&str, &SnowPath)]) -> Manifest {
    let mut references = BTreeMap::new();
    for (key, value) in refs {
        references.insert((*key).to_string(), (*value).clone());
    }
    Manifest {
        schema_version: SCHEMA_VERSION,
        name: name.to_string(),
        contents: BTreeMap::new(),
        references,
        metadata: metadata(),
    }
}

fn make_tree(
    id: &str,
    name: &str,
    entries: &[(&str, &SnowPath)],
    compression: TreeCompression,
) -> FsTree {
    let mut map = BTreeMap::new();
    for (virtual_path, snow_path) in entries {
        map.insert((*virtual_path).to_string(), (*snow_path).clone());
    }
    FsTree {
        header: FsTreeHeader {
            schema_version: SCHEMA_VERSION,
            id: id.to_string(),
            name: name.to_string(),
            parent_id: None,
            timestamp: base_time(),
            compression,
        },
        entries: map,
    }
}

async fn upload_blob(env: &TestEnv, data: &[u8]) -> BlobKey {
    let key = BlobKey::from_bytes(data);
    let result = env
        .store
        .put_blob_with_key(&key, Bytes::copy_from_slice(data))
        .await
        .unwrap();
    assert_eq!(result.blob_key, key);
    assert_eq!(result.size, data.len() as u64);
    key
}

async fn put_manifest(env: &TestEnv, manifest: &Manifest) -> SnowPath {
    env.store.put_manifest(manifest).await.unwrap().snow_path
}

fn fake_snow_path(hex_char: char, name: &str) -> SnowPath {
    let digest = Sha256Hex::from_hex(&hex_char.to_string().repeat(64)).unwrap();
    SnowPath::new(digest, name).unwrap()
}

#[tokio::test]
async fn blob_upload_dedup_stream_and_corruption_detection() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let data = b"hello snowstor blob";
    let key = BlobKey::from_bytes(data);

    let first = env
        .store
        .put_blob_with_key(&key, Bytes::from_static(data))
        .await
        .unwrap();
    assert!(!first.deduplicated);
    assert_eq!(first.size, data.len() as u64);

    let second = env
        .store
        .put_blob_with_key(&key, Bytes::from_static(data))
        .await
        .unwrap();
    assert!(second.deduplicated);
    assert_eq!(second.blob_key, key);

    let stream_result = env
        .store
        .put_blob_stream(stream::iter(vec![
            Ok::<Bytes, StorageError>(Bytes::from_static(b"hello ")),
            Ok(Bytes::from_static(b"snowstor blob")),
        ]))
        .await
        .unwrap();
    assert_eq!(stream_result.blob_key, key);
    assert!(stream_result.deduplicated);
    assert_eq!(stream_result.size, data.len() as u64);

    let new_data = b"streamed new data";
    let new_key = BlobKey::from_bytes(new_data);
    let new_stream_result = env
        .store
        .put_blob_stream(stream::iter(vec![
            Ok::<Bytes, StorageError>(Bytes::from_static(b"streamed ")),
            Ok(Bytes::from_static(b"new data")),
        ]))
        .await
        .unwrap();
    assert_eq!(new_stream_result.blob_key, new_key);
    assert!(!new_stream_result.deduplicated);

    assert_eq!(
        env.store.get_blob(&key).await.unwrap(),
        Bytes::from_static(data)
    );
    assert_eq!(
        env.store.head_blob(&key).await.unwrap(),
        Some(data.len() as u64)
    );

    // Wrong bytes for a key are rejected before upload.
    let wrong = env
        .store
        .put_blob_with_key(&key, Bytes::from_static(b"other"))
        .await;
    assert!(matches!(
        wrong,
        Err(StorageError::UploadDigestMismatch { .. })
    ));

    // Corruption is detected on read.
    env.memory
        .corrupt_raw_bytes(key.s3_key(), b"bit-rot")
        .unwrap();
    let read = env.store.get_blob(&key).await;
    assert!(matches!(read, Err(StorageError::IntegrityMismatch { .. })));

    // Corruption is also detected when a 412 dedup check reads existing bytes.
    let dedup_data = b"dedup corruption check";
    let dedup_key = BlobKey::from_bytes(dedup_data);
    env.store
        .put_blob_with_key(&dedup_key, Bytes::from_static(dedup_data))
        .await
        .unwrap();
    env.memory
        .corrupt_raw_bytes(dedup_key.s3_key(), b"corrupted")
        .unwrap();
    let dedup = env
        .store
        .put_blob_with_key(&dedup_key, Bytes::from_static(dedup_data))
        .await;
    assert!(matches!(dedup, Err(StorageError::IntegrityMismatch { .. })));

    // Staging helpers create and clean `.uploads/` objects.
    let staging_key = env.store.stage_upload(b"staged bytes").await.unwrap();
    assert!(staging_key.starts_with(UPLOADS_PREFIX));
    assert!(env.memory.contains(&staging_key));
    env.store.cleanup_staging(&staging_key).await.unwrap();
    assert!(!env.memory.contains(&staging_key));
    env.store.cleanup_staging(&staging_key).await.unwrap();
}

#[tokio::test]
async fn zero_length_corrupted_blob_is_rejected_before_stream_returned() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let data = b"nonempty blob that gets truncated to zero bytes";
    let key = upload_blob(&env, data).await;

    env.memory.corrupt_raw_bytes(key.s3_key(), b"").unwrap();
    match env.store.get_blob_stream(&key).await {
        Err(StorageError::IntegrityMismatch {
            key: got_key,
            expected,
            actual,
        }) => {
            assert_eq!(got_key, key.s3_key());
            assert_eq!(expected, key.hex());
            assert_eq!(
                actual,
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
            );
        }
        Ok(_) => panic!("expected zero-length corrupted blob to be rejected"),
        Err(other) => panic!("unexpected error: {other}"),
    }
}

#[tokio::test]
async fn genuinely_empty_blob_streams_cleanly() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let empty_key = BlobKey::from_bytes(b"");
    let uploaded = env
        .store
        .put_blob_with_key(&empty_key, Bytes::new())
        .await
        .unwrap();
    assert_eq!(uploaded.size, 0);
    assert_eq!(uploaded.blob_key, empty_key);

    let (mut stream, content_length) = env.store.get_blob_stream(&empty_key).await.unwrap();
    assert_eq!(content_length, Some(0));
    let mut collected = Vec::new();
    while let Some(chunk) = stream.next().await {
        collected.extend_from_slice(&chunk.unwrap());
    }
    assert!(collected.is_empty());
    assert_eq!(env.store.get_blob(&empty_key).await.unwrap(), Bytes::new());
    assert_eq!(
        env.store.verify_blob_integrity(&empty_key).await.unwrap(),
        Some(0)
    );
}

#[tokio::test]
async fn manifest_dag_validation_closure_and_referrers() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);

    // Missing blob dependency.
    let missing_blob = BlobKey::from_bytes(b"not uploaded");
    let missing_blob_manifest = manifest_with_blob("missing-blob", &missing_blob, 12);
    let result = env.store.put_manifest(&missing_blob_manifest).await;
    assert!(matches!(result, Err(StorageError::MissingDependency(_))));

    // Valid multi-level DAG.
    let blob_key = upload_blob(&env, b"leaf contents").await;
    let leaf_manifest = manifest_with_blob("leaf", &blob_key, 13);
    let leaf = put_manifest(&env, &leaf_manifest).await;

    // Dedup on repeated manifest submission.
    let dedup = env.store.put_manifest(&leaf_manifest).await.unwrap();
    assert!(dedup.deduplicated);
    assert_eq!(dedup.snow_path, leaf);

    // Missing child manifest dependency.
    let missing_child = fake_snow_path('a', "missing-child");
    let missing_child_manifest = manifest_with_refs("needs-child", &[("child", &missing_child)]);
    let result = env.store.put_manifest(&missing_child_manifest).await;
    assert!(matches!(result, Err(StorageError::MissingDependency(_))));

    let mid_manifest = manifest_with_refs("mid", &[("leaf", &leaf)]);
    let mid = put_manifest(&env, &mid_manifest).await;
    let root_manifest = manifest_with_refs("root", &[("mid", &mid)]);
    let root = put_manifest(&env, &root_manifest).await;

    let closure = env.store.compute_closure(&root).await.unwrap();
    assert_eq!(closure.objects.len(), 3);
    assert!(closure.objects.contains(&root));
    assert!(closure.objects.contains(&mid));
    assert!(closure.objects.contains(&leaf));
    assert_eq!(closure.blobs.len(), 1);
    assert!(closure.blobs.contains(&blob_key));

    // Pre-existing bytes whose digest does not match their content-addressed
    // path are rejected immediately as IntegrityMismatch; their references are
    // never parsed or followed (valid content-addressed manifests cannot form
    // a cycle, and cycle detection itself is covered by core unit tests).
    let fake_a = fake_snow_path('1', "cycle-a");
    let fake_b = fake_snow_path('2', "cycle-b");
    let cycle_a = manifest_with_refs("cycle-a", &[("b", &fake_b)]);
    let cycle_b = manifest_with_refs("cycle-b", &[("a", &fake_a)]);
    for (path, manifest) in [(&fake_a, &cycle_a), (&fake_b, &cycle_b)] {
        env.store
            .store
            .put_object(PutObjectRequest {
                key: path.s3_key(),
                body: Bytes::from(manifest.canonical_bytes().unwrap()),
                content_type: Some("application/json".to_string()),
                checksum_sha256_b64: None,
                condition: PutCondition::Unconditional,
            })
            .await
            .unwrap();
    }
    let cyclic_root = manifest_with_refs("cyclic-root", &[("a", &fake_a)]);
    let result = env.store.put_manifest(&cyclic_root).await;
    assert!(matches!(
        result,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    let closure_result = env.store.compute_closure(&fake_a).await;
    assert!(matches!(
        closure_result,
        Err(StorageError::IntegrityMismatch { .. })
    ));

    // Referrers and live paths require active Flake roots.
    assert!(env.store.compute_referrers(&leaf).await.unwrap().is_empty());
    assert!(env.store.live_snow_paths().await.unwrap().is_empty());

    let tree = make_tree("tree-1", "main", &[("/root", &root)], TreeCompression::None);
    let tree_result = env.store.put_tree(&tree).await.unwrap();
    env.store
        .pin_tree("main", 0, tree_result.tree_key)
        .await
        .unwrap();

    let live = env.store.live_snow_paths().await.unwrap();
    assert_eq!(live.len(), 3);
    assert!(live.contains(&root));
    assert!(live.contains(&mid));
    assert!(live.contains(&leaf));

    let referrers = env.store.compute_referrers(&leaf).await.unwrap();
    assert_eq!(referrers.len(), 1);
    assert!(referrers.contains(&mid));
    let referrers_mid = env.store.compute_referrers(&mid).await.unwrap();
    assert_eq!(referrers_mid.len(), 1);
    assert!(referrers_mid.contains(&root));
    assert!(env.store.compute_referrers(&root).await.unwrap().is_empty());
}

#[tokio::test]
async fn tree_roundtrip_diff_and_missing_entry_validation() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_key = upload_blob(&env, b"tree blob").await;
    let snow_one = put_manifest(&env, &manifest_with_blob("one", &blob_key, 9)).await;
    let snow_two = put_manifest(&env, &manifest_with_blob("two", &blob_key, 9)).await;

    let tree_a = make_tree(
        "a",
        "main",
        &[("/a", &snow_one), ("/b", &snow_two)],
        TreeCompression::None,
    );
    let result_a = env.store.put_tree(&tree_a).await.unwrap();
    assert_eq!(result_a.entry_count, 2);
    assert_eq!(result_a.tree_key.compression(), TreeCompression::None);
    let parsed_a = env.store.get_tree(&result_a.tree_key).await.unwrap();
    assert_eq!(parsed_a, tree_a);

    let tree_b = make_tree(
        "b",
        "main",
        &[("/b", &snow_one), ("/c", &snow_two)],
        TreeCompression::Zstd,
    );
    let result_b = env.store.put_tree(&tree_b).await.unwrap();
    assert_eq!(result_b.tree_key.compression(), TreeCompression::Zstd);
    let parsed_b = env.store.get_tree(&result_b.tree_key).await.unwrap();
    assert_eq!(parsed_b, tree_b);

    let diff = env
        .store
        .diff_trees(&result_a.tree_key, &result_b.tree_key)
        .await
        .unwrap();
    assert_eq!(diff.added.len(), 1);
    assert_eq!(diff.added[0].virtual_path, "/c");
    assert_eq!(diff.removed.len(), 1);
    assert_eq!(diff.removed[0].virtual_path, "/a");
    assert_eq!(diff.modified.len(), 1);
    assert_eq!(diff.modified[0].virtual_path, "/b");

    // Tree entry pointing at a missing manifest is rejected.
    let missing = fake_snow_path('f', "missing-entry");
    let bad_tree = make_tree(
        "bad",
        "bad",
        &[("/missing", &missing)],
        TreeCompression::None,
    );
    let result = env.store.put_tree(&bad_tree).await;
    assert!(matches!(result, Err(StorageError::MissingDependency(_))));

    // Tampered tree bytes are rejected on read.
    env.memory
        .corrupt_raw_bytes(result_a.tree_key.as_str(), b"corrupted tree")
        .unwrap();
    let read = env.store.get_tree(&result_a.tree_key).await;
    assert!(matches!(read, Err(StorageError::IntegrityMismatch { .. })));
}

#[tokio::test]
async fn flake_evolution_retention_conflict_and_rollback() {
    let env = TestEnv::new(100, 3, ConditionalWriteMode::Auto);

    let blob_key = upload_blob(&env, b"flake blob").await;
    let snow_one = put_manifest(&env, &manifest_with_blob("obj-one", &blob_key, 10)).await;
    let snow_two = put_manifest(&env, &manifest_with_blob("obj-two", &blob_key, 10)).await;

    let tree_one = env
        .store
        .put_tree(&make_tree(
            "t1",
            "main",
            &[("/one", &snow_one)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    let tree_two = env
        .store
        .put_tree(&make_tree(
            "t2",
            "main",
            &[("/two", &snow_two)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;

    let (initial, etag) = env.store.get_flake().await.unwrap();
    assert_eq!(initial.generation, 0);
    assert!(
        etag.is_some(),
        "first archive admission initializes an explicit generation-0 meta/snow.flake"
    );
    assert!(initial.pinned_trees.is_empty());

    let flake1 = env
        .store
        .pin_tree("main", 0, tree_one.clone())
        .await
        .unwrap();
    assert_eq!(flake1.generation, 1);
    assert_eq!(flake1.pinned_trees["main"].tree_key, tree_one);
    assert_eq!(flake1.pinned_trees["main"].history.len(), 1);
    assert_eq!(flake1.history.len(), 1);

    let flake2 = env.store.pin_object(snow_one.clone(), 1).await.unwrap();
    assert_eq!(flake2.generation, 2);
    assert!(flake2.pinned_objects.contains_key(&snow_one));

    let flake3 = env
        .store
        .pin_tree("main", 2, tree_two.clone())
        .await
        .unwrap();
    assert_eq!(flake3.generation, 3);
    assert_eq!(flake3.pinned_trees["main"].tree_key, tree_two);
    assert_eq!(flake3.pinned_trees["main"].history.len(), 2);

    // Stale expected generation is rejected.
    let conflict = env.store.pin_tree("main", 2, tree_one.clone()).await;
    assert!(matches!(
        conflict,
        Err(StorageError::GenerationConflict {
            expected: 2,
            actual: 3
        })
    ));

    let history3 = env.store.get_flake_history().await.unwrap();
    assert_eq!(
        history3.iter().map(|e| e.generation).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );

    let flake4 = env.store.unpin_object(&snow_one, 3).await.unwrap();
    assert_eq!(flake4.generation, 4);
    assert!(flake4.pinned_objects.is_empty());

    let flake5 = env
        .store
        .pin_tree("other", 4, tree_one.clone())
        .await
        .unwrap();
    assert_eq!(flake5.generation, 5);
    let history5 = env.store.get_flake_history().await.unwrap();
    assert_eq!(history5.len(), 3);
    assert_eq!(
        history5.iter().map(|e| e.generation).collect::<Vec<_>>(),
        vec![3, 4, 5]
    );

    // Historical snapshot verification.
    let historical4 = env
        .store
        .get_historical_flake(&history5[1].flake_key)
        .await
        .unwrap();
    assert_eq!(historical4.generation, 4);
    assert!(historical4.pinned_trees.contains_key("main"));
    assert!(!historical4.pinned_trees.contains_key("other"));
    assert!(historical4.pinned_objects.is_empty());

    // Rollback to retained generation 4 restores its trees and objects.
    let rolled_back = env.store.rollback_flake(5, 4).await.unwrap();
    assert_eq!(rolled_back.generation, 6);
    assert!(rolled_back.pinned_trees.contains_key("main"));
    assert_eq!(rolled_back.pinned_trees["main"].tree_key, tree_two);
    assert!(!rolled_back.pinned_trees.contains_key("other"));
    assert!(rolled_back.pinned_objects.is_empty());
    assert_eq!(
        rolled_back
            .history
            .iter()
            .map(|e| e.generation)
            .collect::<Vec<_>>(),
        vec![4, 5, 6]
    );

    // Rollback to retained generation 5 restores the extra tree pin.
    let rolled_back_again = env.store.rollback_flake(6, 5).await.unwrap();
    assert_eq!(rolled_back_again.generation, 7);
    assert!(rolled_back_again.pinned_trees.contains_key("main"));
    assert!(rolled_back_again.pinned_trees.contains_key("other"));
    assert_eq!(rolled_back_again.pinned_trees["other"].tree_key, tree_one);

    // A generation trimmed out of the retention window cannot be rolled back to.
    let trimmed = env.store.rollback_flake(7, 3).await;
    assert!(matches!(trimmed, Err(StorageError::NotFound(_))));

    let (current, etag) = env.store.get_flake().await.unwrap();
    assert_eq!(current.generation, 7);
    assert!(etag.is_some());
}

#[tokio::test]
async fn conditional_write_modes_auto_require_and_off() {
    // Auto: server lacks conditional writes -> fall back cleanly.
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new()
        .with_clock(clock.clock())
        .with_capabilities(false, false, false);
    let env = TestEnv::from_memory(memory, clock, 100, 20, ConditionalWriteMode::Auto);
    let capabilities = env.store.capabilities().await.unwrap();
    assert!(!capabilities.if_none_match);
    assert!(!capabilities.if_match);
    assert!(!capabilities.checksum_sha256);

    let data = b"auto fallback";
    let key = BlobKey::from_bytes(data);
    let first = env
        .store
        .put_blob_with_key(&key, Bytes::from_static(data))
        .await
        .unwrap();
    assert!(!first.deduplicated);
    let second = env
        .store
        .put_blob_with_key(&key, Bytes::from_static(data))
        .await
        .unwrap();
    // Without If-None-Match enforcement the write overwrote instead of deduping.
    assert!(!second.deduplicated);

    let snow = put_manifest(&env, &manifest_with_blob("auto", &key, data.len() as u64)).await;
    let tree = make_tree(
        "auto-tree",
        "main",
        &[("/auto", &snow)],
        TreeCompression::None,
    );
    let tree_key = env.store.put_tree(&tree).await.unwrap().tree_key;
    let flake = env.store.pin_tree("main", 0, tree_key).await.unwrap();
    assert_eq!(flake.generation, 1);

    // Require: fail closed when conditional writes are unsupported.
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new()
        .with_clock(clock.clock())
        .with_capabilities(false, false, false);
    let env = TestEnv::from_memory(memory, clock, 100, 20, ConditionalWriteMode::Require);
    let data = b"require fail closed";
    let key = BlobKey::from_bytes(data);
    let result = env
        .store
        .put_blob_with_key(&key, Bytes::from_static(data))
        .await;
    assert!(matches!(
        result,
        Err(StorageError::ConditionalWriteUnsupported(_))
    ));
    let tree = make_tree("require-tree", "main", &[], TreeCompression::None);
    let tree_result = env.store.put_tree(&tree).await;
    assert!(matches!(
        tree_result,
        Err(StorageError::ConditionalWriteUnsupported(_))
    ));
    let staging = env.store.stage_upload(b"stage").await;
    // Staging uses unconditional PUTs but still probes checksum capability.
    assert!(staging.is_ok());

    // Off: succeeds without sending conditional headers.
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new()
        .with_clock(clock.clock())
        .with_capabilities(true, true, true);
    let env = TestEnv::from_memory(memory, clock, 100, 20, ConditionalWriteMode::Off);
    let data = b"off mode";
    let key = BlobKey::from_bytes(data);
    let first = env
        .store
        .put_blob_with_key(&key, Bytes::from_static(data))
        .await
        .unwrap();
    assert!(!first.deduplicated);
    let second = env
        .store
        .put_blob_with_key(&key, Bytes::from_static(data))
        .await
        .unwrap();
    // If If-None-Match had been sent, the second write would have been a 412 dedup.
    assert!(!second.deduplicated);

    let tree = make_tree("off-tree", "main", &[], TreeCompression::None);
    let tree_key = env.store.put_tree(&tree).await.unwrap().tree_key;
    let flake = env.store.pin_tree("main", 0, tree_key).await.unwrap();
    assert_eq!(flake.generation, 1);
}

#[tokio::test]
async fn gc_dry_run_reports_would_delete_without_deleting() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let live_data = b"live blob";
    let live_blob = upload_blob(&env, live_data).await;
    let live_snow = put_manifest(
        &env,
        &manifest_with_blob("live", &live_blob, live_data.len() as u64),
    )
    .await;
    let live_tree = env
        .store
        .put_tree(&make_tree(
            "live",
            "main",
            &[("/live", &live_snow)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store
        .pin_tree("main", 0, live_tree.clone())
        .await
        .unwrap();

    let orphan_data = b"orphan blob";
    let orphan_blob = upload_blob(&env, orphan_data).await;
    let orphan_key = orphan_blob.s3_key();
    let staging_key = env.store.stage_upload(b"stale upload").await.unwrap();

    env.clock.advance_secs(1_000);
    let report = env
        .store
        .gc(GcOptions {
            dry_run: true,
            grace_period_secs: None,
            now_override: None,
            allow_empty_root: false,
        })
        .await
        .unwrap();

    assert!(report.dry_run);
    assert_eq!(report.grace_period_secs, 100);
    assert_eq!(report.root_flake_generations, vec![1]);
    assert_eq!(report.marked_trees, 1);
    assert_eq!(report.marked_objects, 1);
    assert_eq!(report.marked_blobs, 1);
    assert_eq!(report.marked_flake_histories, 1);
    assert!(report.deleted_keys.is_empty());
    assert!(report.skipped_grace_period.is_empty());
    assert!(report.would_delete_keys.contains(&orphan_key));
    assert!(report.would_delete_keys.contains(&staging_key));
    assert!(!report.would_delete_keys.contains(&live_blob.s3_key()));
    assert!(!report.would_delete_keys.contains(&live_snow.s3_key()));
    assert!(!report
        .would_delete_keys
        .contains(&live_tree.as_str().to_string()));

    // Dry run must not delete anything.
    assert!(env.memory.contains(&orphan_key));
    assert!(env.memory.contains(&staging_key));
    assert!(env.memory.contains(live_blob.s3_key()));
    assert!(env.memory.contains(live_snow.s3_key()));
    assert!(env.memory.contains(live_tree.as_str()));
}

#[tokio::test]
async fn gc_grace_period_protects_then_deletes_orphans_and_uploads() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let live_blob = upload_blob(&env, b"kept live blob").await;
    let live_snow = put_manifest(&env, &manifest_with_blob("kept", &live_blob, 14)).await;
    let live_tree = env
        .store
        .put_tree(&make_tree(
            "kept",
            "main",
            &[("/kept", &live_snow)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store
        .pin_tree("main", 0, live_tree.clone())
        .await
        .unwrap();

    let orphan_blob_data = b"orphan within grace";
    let orphan_blob = upload_blob(&env, orphan_blob_data).await;
    let orphan_manifest = put_manifest(
        &env,
        &manifest_with_blob("orphan", &orphan_blob, orphan_blob_data.len() as u64),
    )
    .await;
    let staging_key = env
        .store
        .stage_upload(b"stale staged upload")
        .await
        .unwrap();

    let unmarked_keys = vec![
        orphan_blob.s3_key(),
        orphan_manifest.s3_key(),
        staging_key.clone(),
    ];

    // Within the grace period all unmarked keys are protected.
    let report = env.store.gc(GcOptions::default()).await.unwrap();
    assert!(report.deleted_keys.is_empty());
    assert!(report.would_delete_keys.is_empty());
    for key in &unmarked_keys {
        assert!(report.skipped_grace_period.contains(key));
        assert!(env.memory.contains(key));
    }
    assert!(!report.skipped_grace_period.contains(&live_blob.s3_key()));

    env.clock.advance_secs(50);
    let report = env.store.gc(GcOptions::default()).await.unwrap();
    assert!(report.deleted_keys.is_empty());
    for key in &unmarked_keys {
        assert!(report.skipped_grace_period.contains(key));
        assert!(env.memory.contains(key));
    }

    // Past the grace period all unmarked keys are swept.
    env.clock.advance_secs(100);
    let report = env.store.gc(GcOptions::default()).await.unwrap();
    assert_eq!(report.skipped_grace_period.len(), 0);
    for key in &unmarked_keys {
        assert!(report.deleted_keys.contains(key));
        assert!(!env.memory.contains(key));
    }
    assert!(env.memory.contains(live_blob.s3_key()));
    assert!(env.memory.contains(live_snow.s3_key()));
    assert!(env.memory.contains(live_tree.as_str()));
}

#[tokio::test]
async fn gc_history_root_protection_and_expiration() {
    let env = TestEnv::new(100, 2, ConditionalWriteMode::Auto);
    let blob_data = b"history protected blob";
    let blob_key = upload_blob(&env, blob_data).await;
    let snow_path = put_manifest(
        &env,
        &manifest_with_blob("history-obj", &blob_key, blob_data.len() as u64),
    )
    .await;
    let tree_key = env
        .store
        .put_tree(&make_tree(
            "history-tree",
            "main",
            &[("/history", &snow_path)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;

    // Generation 1 pins the tree, generation 2 unpins it.
    let flake1 = env
        .store
        .pin_tree("main", 0, tree_key.clone())
        .await
        .unwrap();
    assert_eq!(flake1.generation, 1);
    let flake2 = env.store.unpin_tree("main", 1).await.unwrap();
    assert_eq!(flake2.generation, 2);
    let retained_history_keys: Vec<String> = flake2
        .history
        .iter()
        .map(|entry| entry.flake_key.as_str().to_string())
        .collect();
    assert_eq!(retained_history_keys.len(), 2);

    // Move past the grace period: history gen 1 still protects the tree chain.
    env.clock.advance_secs(1_000);
    let report = env.store.gc(GcOptions::default()).await.unwrap();
    assert_eq!(report.root_flake_generations, vec![1, 2]);
    assert_eq!(report.marked_trees, 1);
    assert_eq!(report.marked_objects, 1);
    assert_eq!(report.marked_blobs, 1);
    assert_eq!(report.marked_flake_histories, 2);
    assert!(report.deleted_keys.is_empty());
    assert!(report.skipped_grace_period.is_empty());
    assert!(env.memory.contains(blob_key.s3_key()));
    assert!(env.memory.contains(snow_path.s3_key()));
    assert!(env.memory.contains(tree_key.as_str()));
    for key in &retained_history_keys {
        assert!(env.memory.contains(key));
    }

    // Rollback to retained generation 1 succeeds with zero 404s.
    let rolled_back = env.store.rollback_flake(2, 1).await.unwrap();
    assert_eq!(rolled_back.generation, 3);
    assert_eq!(rolled_back.pinned_trees["main"].tree_key, tree_key);
    assert_eq!(
        env.store.get_tree(&tree_key).await.unwrap().entries.len(),
        1
    );
    assert_eq!(
        env.store.get_manifest(&snow_path).await.unwrap(),
        manifest_with_blob("history-obj", &blob_key, blob_data.len() as u64)
    );
    assert_eq!(
        env.store.get_blob(&blob_key).await.unwrap(),
        Bytes::from_static(blob_data)
    );

    // Push the old tree out of retention and unpin it again.
    let flake4 = env.store.unpin_tree("main", 3).await.unwrap();
    assert_eq!(flake4.generation, 4);

    let dummy_data = b"dummy live blob";
    let dummy_blob = upload_blob(&env, dummy_data).await;
    let dummy_snow = put_manifest(
        &env,
        &manifest_with_blob("dummy", &dummy_blob, dummy_data.len() as u64),
    )
    .await;
    let flake5 = env.store.pin_object(dummy_snow.clone(), 4).await.unwrap();
    assert_eq!(flake5.generation, 5);
    assert_eq!(
        flake5
            .history
            .iter()
            .map(|entry| entry.generation)
            .collect::<Vec<_>>(),
        vec![4, 5]
    );
    let active_history_keys: Vec<String> = flake5
        .history
        .iter()
        .map(|entry| entry.flake_key.as_str().to_string())
        .collect();
    let all_history_keys: Vec<String> = env
        .memory
        .keys()
        .into_iter()
        .filter(|key| key.starts_with(FLAKE_HISTORY_PREFIX))
        .collect();
    let expired_history_keys: Vec<String> = all_history_keys
        .into_iter()
        .filter(|key| !active_history_keys.contains(key))
        .collect();
    assert!(!expired_history_keys.is_empty());

    env.clock.advance_secs(1_000);
    let report = env.store.gc(GcOptions::default()).await.unwrap();
    assert_eq!(report.root_flake_generations, vec![4, 5]);
    assert!(report.deleted_keys.contains(&blob_key.s3_key()));
    assert!(report.deleted_keys.contains(&snow_path.s3_key()));
    assert!(report.deleted_keys.contains(&tree_key.as_str().to_string()));
    for key in &expired_history_keys {
        assert!(report.deleted_keys.contains(key), "missing {key}");
        assert!(!env.memory.contains(key), "history still present: {key}");
    }
    for key in &active_history_keys {
        assert!(!report.deleted_keys.contains(key));
        assert!(env.memory.contains(key));
    }
    assert!(!env.memory.contains(blob_key.s3_key()));
    assert!(!env.memory.contains(snow_path.s3_key()));
    assert!(!env.memory.contains(tree_key.as_str()));
    assert!(matches!(
        env.store.get_tree(&tree_key).await,
        Err(StorageError::NotFound(_))
    ));
    assert!(matches!(
        env.store.get_manifest(&snow_path).await,
        Err(StorageError::NotFound(_))
    ));
    assert_eq!(env.store.head_blob(&blob_key).await.unwrap(), None);
    assert_eq!(
        env.store.get_blob(&dummy_blob).await.unwrap(),
        Bytes::from_static(dummy_data)
    );
    assert!(env.memory.contains(dummy_snow.s3_key()));
    assert!(!env
        .memory
        .keys()
        .iter()
        .any(|key| key.starts_with(BLOBS_PREFIX) && key == &blob_key.s3_key()));
}

#[tokio::test]
async fn scrub_detects_blob_and_manifest_bitrot() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_data = b"scrub blob contents";
    let blob_key = upload_blob(&env, blob_data).await;
    let snow_path = put_manifest(
        &env,
        &manifest_with_blob("scrub-obj", &blob_key, blob_data.len() as u64),
    )
    .await;
    let tree_key = env
        .store
        .put_tree(&make_tree(
            "scrub-tree",
            "main",
            &[("/scrub", &snow_path)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store.pin_tree("main", 0, tree_key).await.unwrap();

    let clean = env.store.scrub().await.unwrap();
    assert!(clean.ok);
    assert!(clean.corrupted.is_empty());
    assert_eq!(clean.checked_trees, 1);
    assert_eq!(clean.checked_objects, 1);
    assert_eq!(clean.checked_blobs, 1);
    assert_eq!(clean.checked_history_flakes, 1);

    // Inject bit-rot into the blob.
    env.memory
        .corrupt_raw_bytes(blob_key.s3_key(), b"corrupted blob bytes")
        .unwrap();
    let report = env.store.scrub().await.unwrap();
    assert!(!report.ok);
    assert_eq!(report.corrupted.len(), 1);
    assert_eq!(report.corrupted[0].kind, "blob");
    assert_eq!(report.corrupted[0].key, blob_key.s3_key());
    assert!(report.corrupted[0].error.contains("digest"));

    // Restore the blob and inject bit-rot into the manifest instead.
    env.memory
        .corrupt_raw_bytes(blob_key.s3_key(), blob_data)
        .unwrap();
    let manifest_report = env.store.scrub().await.unwrap();
    assert!(manifest_report.ok);

    env.memory
        .corrupt_raw_bytes(snow_path.s3_key(), b"{not valid json")
        .unwrap();
    let report = env.store.scrub().await.unwrap();
    assert!(!report.ok);
    assert!(report
        .corrupted
        .iter()
        .any(|item| item.kind == "object" && item.key == snow_path.s3_key()));
}

struct GatedObjectStore {
    inner: MemoryObjectStore,
    list_entered: Arc<tokio::sync::Notify>,
    list_release: Arc<tokio::sync::Notify>,
    gate_blobs_list: Arc<AtomicBool>,
}

impl ObjectStore for GatedObjectStore {
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move { ObjectStore::ensure_bucket(&self.inner).await })
    }

    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move { ObjectStore::put_object(&self.inner, req).await })
    }

    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move { ObjectStore::put_object_stream(&self.inner, req).await })
    }

    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>> {
        Box::pin(async move { ObjectStore::get_object(&self.inner, key).await })
    }

    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>> {
        Box::pin(async move { ObjectStore::get_object_stream(&self.inner, key).await })
    }

    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>> {
        Box::pin(async move { ObjectStore::head_object(&self.inner, key).await })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move { ObjectStore::delete_object(&self.inner, key).await })
    }

    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>> {
        Box::pin(async move {
            if self.gate_blobs_list.load(Ordering::Acquire) && prefix == BLOBS_PREFIX {
                self.list_entered.notify_one();
                self.list_release.notified().await;
            }
            ObjectStore::list_objects(&self.inner, prefix).await
        })
    }

    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>> {
        Box::pin(async move { ObjectStore::capabilities(&self.inner).await })
    }
}

#[tokio::test]
async fn gc_serializes_with_flake_lock_and_concurrent_pin_cannot_be_swept() {
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new().with_clock(clock.clock());
    let list_entered = Arc::new(tokio::sync::Notify::new());
    let list_release = Arc::new(tokio::sync::Notify::new());
    let gate_blobs_list = Arc::new(AtomicBool::new(false));
    let gated = Arc::new(GatedObjectStore {
        inner: memory.clone(),
        list_entered: list_entered.clone(),
        list_release: list_release.clone(),
        gate_blobs_list: Arc::clone(&gate_blobs_list),
    });
    let store = Arc::new(SnowStore::new_with_clock(
        gated.clone(),
        GcConfig {
            grace_period_secs: 10,
        },
        FlakeConfig {
            history_retention: 20,
        },
        ConditionalWriteMode::Auto,
        clock.clock(),
    ));

    let live_data = b"live blob for gc lock";
    let live_blob = BlobKey::from_bytes(live_data);
    store
        .put_blob_with_key(&live_blob, Bytes::from_static(live_data))
        .await
        .unwrap();
    let live_manifest = manifest_with_blob("live-lock", &live_blob, live_data.len() as u64);
    let live_snow = store.put_manifest(&live_manifest).await.unwrap().snow_path;
    let live_tree = store
        .put_tree(&make_tree(
            "lock-tree",
            "main",
            &[("/live", &live_snow)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    store.pin_tree("main", 0, live_tree).await.unwrap();

    let candidate_data = b"candidate blob for gc lock";
    let candidate_blob = BlobKey::from_bytes(candidate_data);
    store
        .put_blob_with_key(&candidate_blob, Bytes::from_static(candidate_data))
        .await
        .unwrap();
    let candidate_manifest = manifest_with_blob(
        "candidate-lock",
        &candidate_blob,
        candidate_data.len() as u64,
    );
    let candidate = store
        .put_manifest(&candidate_manifest)
        .await
        .unwrap()
        .snow_path;
    let candidate_key = candidate.s3_key();
    clock.advance_secs(100);
    gate_blobs_list.store(true, Ordering::Release);

    let gc_store = Arc::clone(&store);
    let gc_handle = tokio::spawn(async move { gc_store.gc(GcOptions::default()).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), list_entered.notified())
        .await
        .unwrap();

    let pin_started = Arc::new(tokio::sync::Notify::new());
    let pin_store = Arc::clone(&store);
    let pin_candidate = candidate.clone();
    let pin_started_task = Arc::clone(&pin_started);
    let pin_handle = tokio::spawn(async move {
        pin_started_task.notify_one();
        pin_store.pin_object(pin_candidate, 1).await
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), pin_started.notified())
        .await
        .unwrap();
    // `notify_one` runs immediately before the pin future is polled in the same
    // task poll, so by the time this task is scheduled the pin task has already
    // reached the flake_lock await and is blocked behind GC.
    assert!(
        !pin_handle.is_finished(),
        "pin_object must block while GC holds flake_lock"
    );
    list_release.notify_one();

    let report = gc_handle.await.unwrap().unwrap();
    assert!(report.deleted_keys.contains(&candidate_key));
    let pin_result = pin_handle.await.unwrap();
    assert!(matches!(
        pin_result,
        Err(StorageError::MissingDependency(_))
    ));
    assert!(!memory.contains(&candidate_key));
    let (flake, _) = store.get_flake().await.unwrap();
    assert_eq!(flake.generation, 1);
}

#[tokio::test]
async fn missing_active_flake_fails_closed_for_gc_and_scrub() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_data = b"live blob before root deletion";
    let blob_key = upload_blob(&env, blob_data).await;
    let snow_path = put_manifest(
        &env,
        &manifest_with_blob("before-delete", &blob_key, blob_data.len() as u64),
    )
    .await;
    let tree_key = env
        .store
        .put_tree(&make_tree(
            "root-del",
            "main",
            &[("/x", &snow_path)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store
        .pin_tree("main", 0, tree_key.clone())
        .await
        .unwrap();
    let orphan_key = upload_blob(&env, b"orphan old blob").await.s3_key();
    let staging_key = env.store.stage_upload(b"old staging").await.unwrap();
    env.clock.advance_secs(1_000);
    env.memory.delete_object(ACTIVE_FLAKE_KEY).await.unwrap();

    let gc_result = env.store.gc(GcOptions::default()).await;
    assert!(matches!(
        gc_result,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(!env.memory.contains(ACTIVE_FLAKE_KEY));
    assert!(env.memory.contains(blob_key.s3_key()));
    assert!(env.memory.contains(snow_path.s3_key()));
    assert!(env.memory.contains(tree_key.as_str()));
    assert!(env.memory.contains(&orphan_key));
    assert!(env.memory.contains(&staging_key));

    let scrub_result = env.store.scrub().await;
    assert!(matches!(
        scrub_result,
        Err(StorageError::MissingActiveFlake(_))
    ));

    // Opt-in allow_empty_root permits GC to proceed.
    let report = env
        .store
        .gc(GcOptions {
            dry_run: true,
            allow_empty_root: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(report.root_flake_generations.is_empty());
    assert!(report.would_delete_keys.contains(&orphan_key));
}

#[tokio::test]
async fn malformed_key_rejected_by_cleanup_staging_and_gc() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_key = upload_blob(&env, b"live for malformed test").await;
    let snow = put_manifest(&env, &manifest_with_blob("live-malformed", &blob_key, 24)).await;
    let tree = env
        .store
        .put_tree(&make_tree(
            "malformed-tree",
            "main",
            &[("/live", &snow)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store.pin_tree("main", 0, tree).await.unwrap();
    let flake_before = env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap();

    let malformed = ".uploads/../meta/snow.flake";
    let cleanup = env.store.cleanup_staging(malformed).await;
    assert!(matches!(cleanup, Err(StorageError::InvalidState(_))));
    assert_eq!(
        env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap(),
        flake_before
    );
    assert!(env.store.cleanup_staging(".uploads/").await.is_err());

    env.memory
        .put_object(PutObjectRequest {
            key: malformed.to_string(),
            body: Bytes::from_static(b"bad"),
            content_type: None,
            checksum_sha256_b64: None,
            condition: PutCondition::Unconditional,
        })
        .await
        .unwrap();
    let old_orphan = upload_blob(&env, b"old orphan before malformed gc")
        .await
        .s3_key();
    env.clock.advance_secs(1_000);
    let gc_result = env.store.gc(GcOptions::default()).await;
    assert!(matches!(gc_result, Err(StorageError::InvalidState(_))));
    assert_eq!(
        env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap(),
        flake_before
    );
    assert!(env.memory.contains(&old_orphan));
    assert!(env.memory.contains(malformed));
}

#[tokio::test]
async fn streaming_uploads_enforce_limits_and_verify_blob_stream() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let data = b"streaming payload with bounded limit";
    let key = BlobKey::from_bytes(data);
    let result = env
        .store
        .put_blob_with_key_stream(
            &key,
            stream::iter(vec![
                Ok::<Bytes, StorageError>(Bytes::from_static(b"streaming ")),
                Ok(Bytes::from_static(b"payload with bounded limit")),
            ]),
            Some(data.len() as u64),
        )
        .await
        .unwrap();
    assert_eq!(result.blob_key, key);
    assert_eq!(result.size, data.len() as u64);
    assert!(!result.deduplicated);
    let dedup = env
        .store
        .put_blob_with_key_stream(
            &key,
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from_static(data))]),
            Some(data.len() as u64),
        )
        .await
        .unwrap();
    assert!(dedup.deduplicated);

    let wrong_key = BlobKey::from_bytes(b"different data");
    let wrong = env
        .store
        .put_blob_with_key_stream(
            &wrong_key,
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from_static(data))]),
            None,
        )
        .await;
    assert!(matches!(
        wrong,
        Err(StorageError::UploadDigestMismatch { .. })
    ));

    let too_large = env
        .store
        .put_blob_stream_bounded(
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from_static(
                b"0123456789",
            ))]),
            Some(5),
        )
        .await;
    assert!(matches!(
        too_large,
        Err(StorageError::PayloadTooLarge { limit: 5 })
    ));

    let (mut stream, len) = env.store.get_blob_stream(&key).await.unwrap();
    assert_eq!(len, Some(data.len() as u64));
    let mut collected = Vec::new();
    while let Some(chunk) = stream.next().await {
        collected.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(collected, data);
    assert_eq!(
        env.store.verify_blob_integrity(&key).await.unwrap(),
        Some(data.len() as u64)
    );

    env.memory
        .corrupt_raw_bytes(key.s3_key(), b"corrupted stream")
        .unwrap();
    let verify = env.store.verify_blob_integrity(&key).await;
    assert!(matches!(
        verify,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    let (mut stream, content_length) = env.store.get_blob_stream(&key).await.unwrap();
    let content_length = content_length.expect("content length");
    let mut saw_error = false;
    let mut yielded = 0u64;
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(bytes) => yielded += bytes.len() as u64,
            Err(StorageError::IntegrityMismatch { .. }) => saw_error = true,
            Err(other) => panic!("unexpected stream error: {other}"),
        }
    }
    assert!(saw_error);
    assert!(
        yielded < content_length,
        "corrupted stream yielded {yielded} of {content_length} bytes before error"
    );
    let missing_key = BlobKey::from_bytes(b"missing blob");
    assert_eq!(
        env.store.verify_blob_integrity(&missing_key).await.unwrap(),
        None
    );

    let staging = env
        .store
        .stage_upload_stream(stream::iter(vec![Ok::<Bytes, StorageError>(
            Bytes::from_static(b"stage stream"),
        )]))
        .await
        .unwrap();
    assert!(env.memory.contains(&staging));
    env.store.cleanup_staging(&staging).await.unwrap();
    assert!(!env.memory.contains(&staging));
}

#[tokio::test]
async fn corrupted_manifest_fails_immediately_with_integrity_mismatch() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_key = upload_blob(&env, b"manifest corruption blob").await;
    let leaf_manifest = manifest_with_blob("leaf-corrupt", &blob_key, 23);
    let leaf = put_manifest(&env, &leaf_manifest).await;
    let tree = env
        .store
        .put_tree(&make_tree(
            "corrupt-tree",
            "main",
            &[("/leaf", &leaf)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store.pin_tree("main", 0, tree.clone()).await.unwrap();

    let missing = fake_snow_path('e', "missing-follow");
    let tampered = manifest_with_refs("tampered", &[("missing", &missing)]);
    env.memory
        .corrupt_raw_bytes(leaf.s3_key(), tampered.canonical_bytes().unwrap())
        .unwrap();

    let closure = env.store.compute_closure(&leaf).await;
    assert!(matches!(
        closure,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    let parent = manifest_with_refs("parent-corrupt", &[("leaf", &leaf)]);
    let put = env.store.put_manifest(&parent).await;
    assert!(matches!(put, Err(StorageError::IntegrityMismatch { .. })));

    // Re-pinning the same tree must reject the corrupted dependency closure.
    let repin = env.store.pin_tree("main", 1, tree).await;
    assert!(matches!(repin, Err(StorageError::IntegrityMismatch { .. })));
    let referrers = env.store.compute_referrers(&leaf).await;
    assert!(matches!(
        referrers,
        Err(StorageError::IntegrityMismatch { .. })
    ));

    env.clock.advance_secs(1_000);
    let gc = env.store.gc(GcOptions::default()).await;
    assert!(matches!(gc, Err(StorageError::IntegrityMismatch { .. })));
    assert!(env.memory.contains(leaf.s3_key()));
    assert!(env.memory.contains(blob_key.s3_key()));
}

#[tokio::test]
async fn compute_referrers_uses_only_active_flake_roots() {
    let env = TestEnv::new(100, 5, ConditionalWriteMode::Auto);
    let blob_key = upload_blob(&env, b"referrer active only blob").await;
    let leaf = put_manifest(&env, &manifest_with_blob("ref-leaf", &blob_key, 26)).await;
    let mid = put_manifest(&env, &manifest_with_refs("ref-mid", &[("leaf", &leaf)])).await;
    let tree = env
        .store
        .put_tree(&make_tree(
            "ref-tree",
            "main",
            &[("/mid", &mid)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store.pin_tree("main", 0, tree).await.unwrap();
    let active_referrers = env.store.compute_referrers(&leaf).await.unwrap();
    assert_eq!(active_referrers.len(), 1);
    assert!(active_referrers.contains(&mid));

    env.store.unpin_tree("main", 1).await.unwrap();
    assert_eq!(env.store.get_flake_history().await.unwrap().len(), 2);
    assert!(env.store.compute_referrers(&leaf).await.unwrap().is_empty());
}

#[tokio::test]
async fn history_retention_reduction_is_consistent_across_operations() {
    let env = TestEnv::new(100, 5, ConditionalWriteMode::Auto);
    let blob_key = upload_blob(&env, b"retention blob").await;
    let snow_path = put_manifest(&env, &manifest_with_blob("retention-obj", &blob_key, 14)).await;
    let tree_key = env
        .store
        .put_tree(&make_tree(
            "retention-tree",
            "main",
            &[("/retention", &snow_path)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store
        .pin_tree("main", 0, tree_key.clone())
        .await
        .unwrap();
    env.store.unpin_tree("main", 1).await.unwrap();
    env.store
        .pin_tree("main", 2, tree_key.clone())
        .await
        .unwrap();
    env.store.unpin_tree("main", 3).await.unwrap();
    let flake5 = env.store.pin_tree("main", 4, tree_key).await.unwrap();
    assert_eq!(flake5.generation, 5);
    assert_eq!(flake5.history.len(), 5);

    // Restart with a reduced retention window sharing the same S3 state.
    let store = SnowStore::new_with_clock(
        Arc::new(env.memory.clone()),
        GcConfig {
            grace_period_secs: 100,
        },
        FlakeConfig {
            history_retention: 2,
        },
        ConditionalWriteMode::Auto,
        env.clock.clock(),
    );

    let retained = store.get_flake_history().await.unwrap();
    assert_eq!(
        retained
            .iter()
            .map(|entry| entry.generation)
            .collect::<Vec<_>>(),
        vec![4, 5]
    );
    let retained_keys: Vec<String> = retained
        .iter()
        .map(|entry| entry.flake_key.as_str().to_string())
        .collect();
    let all_history_keys: Vec<String> = env
        .memory
        .keys()
        .into_iter()
        .filter(|key| key.starts_with(FLAKE_HISTORY_PREFIX))
        .collect();
    let expired_keys: Vec<String> = all_history_keys
        .into_iter()
        .filter(|key| !retained_keys.contains(key))
        .collect();
    assert_eq!(expired_keys.len(), 3);

    // Rollback only sees the same reduced window.
    let trimmed = store.rollback_flake(5, 3).await;
    assert!(matches!(trimmed, Err(StorageError::NotFound(_))));

    env.clock.advance_secs(1_000);
    let gc_report = store.gc(GcOptions::default()).await.unwrap();
    assert_eq!(gc_report.root_flake_generations, vec![4, 5]);
    assert_eq!(gc_report.marked_flake_histories, 2);
    for key in &expired_keys {
        assert!(gc_report.deleted_keys.contains(key), "missing {key}");
        assert!(!env.memory.contains(key));
    }
    for key in &retained_keys {
        assert!(!gc_report.deleted_keys.contains(key));
        assert!(env.memory.contains(key));
    }

    let scrub_report = store.scrub().await.unwrap();
    assert!(scrub_report.ok);
    assert_eq!(scrub_report.checked_history_flakes, 2);

    let rolled_back = store.rollback_flake(5, 4).await.unwrap();
    assert_eq!(rolled_back.generation, 6);
    assert_eq!(
        store
            .get_flake_history()
            .await
            .unwrap()
            .iter()
            .map(|entry| entry.generation)
            .collect::<Vec<_>>(),
        vec![5, 6]
    );
}

#[tokio::test]
async fn pin_rejects_mixed_age_missing_blob_dependency_without_mutating_flake() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);

    // Establish an active flake at generation 1 with a live root.
    let live_data = b"live root blob";
    let live_blob = upload_blob(&env, live_data).await;
    let live_snow = put_manifest(
        &env,
        &manifest_with_blob("live-root", &live_blob, live_data.len() as u64),
    )
    .await;
    let live_tree = env
        .store
        .put_tree(&make_tree(
            "mixed-age-live",
            "main",
            &[("/live", &live_snow)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store.pin_tree("main", 0, live_tree).await.unwrap();
    let flake_before = env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap();
    let history_before: Vec<String> = env
        .memory
        .keys()
        .into_iter()
        .filter(|key| key.starts_with(FLAKE_HISTORY_PREFIX))
        .collect();

    // Upload old unpinned blob B, advance past the grace period, then upload a
    // fresh manifest M that references B within the grace period.
    let old_blob_data = b"old unpinned blob B";
    let old_blob = upload_blob(&env, old_blob_data).await;
    env.clock.advance_secs(500);
    let mixed_manifest = manifest_with_blob("mixed-age", &old_blob, old_blob_data.len() as u64);
    let mixed = put_manifest(&env, &mixed_manifest).await;
    let mixed_key = mixed.s3_key();

    // GC keeps fresh M under grace but sweeps old unpinned B.
    let report = env.store.gc(GcOptions::default()).await.unwrap();
    assert!(!report.deleted_keys.contains(&mixed_key));
    assert!(env.memory.contains(&mixed_key));
    assert!(report.deleted_keys.contains(&old_blob.s3_key()));
    assert!(!env.memory.contains(old_blob.s3_key()));

    // Pinning M must fail dependency closure validation and leave the flake
    // byte-for-byte unchanged (no new history snapshot or active flake write).
    let pin_result = env.store.pin_object(mixed, 1).await;
    assert!(matches!(
        pin_result,
        Err(StorageError::MissingDependency(_))
    ));
    assert_eq!(
        env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap(),
        flake_before
    );
    let history_after: Vec<String> = env
        .memory
        .keys()
        .into_iter()
        .filter(|key| key.starts_with(FLAKE_HISTORY_PREFIX))
        .collect();
    assert_eq!(history_after.len(), history_before.len());
    let (flake, _) = env.store.get_flake().await.unwrap();
    assert_eq!(flake.generation, 1);
    assert!(flake.pinned_objects.is_empty());
}

#[tokio::test]
async fn missing_active_flake_with_history_fails_closed_for_read_queries() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_data = b"flake history read guard blob";
    let blob_key = upload_blob(&env, blob_data).await;
    let snow_one = put_manifest(
        &env,
        &manifest_with_blob("read-guard-one", &blob_key, blob_data.len() as u64),
    )
    .await;
    let flake = env.store.pin_object(snow_one.clone(), 0).await.unwrap();
    assert_eq!(flake.generation, 1);
    let history: Vec<String> = env
        .memory
        .keys()
        .into_iter()
        .filter(|key| key.starts_with(FLAKE_HISTORY_PREFIX))
        .collect();
    assert!(!history.is_empty());

    env.memory.delete_object(ACTIVE_FLAKE_KEY).await.unwrap();

    assert!(matches!(
        env.store.get_flake().await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(matches!(
        env.store.get_flake_history().await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(matches!(
        env.store.compute_referrers(&snow_one).await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(matches!(
        env.store.live_snow_paths().await,
        Err(StorageError::MissingActiveFlake(_))
    ));

    // A genuinely uninitialized archive (no active flake and no history) still
    // behaves as an empty generation-0 archive.
    let empty_env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let (empty_flake, empty_etag) = empty_env.store.get_flake().await.unwrap();
    assert_eq!(empty_flake.generation, 0);
    assert!(empty_flake.pinned_trees.is_empty());
    assert!(empty_flake.pinned_objects.is_empty());
    assert!(empty_etag.is_none());
    assert!(empty_env
        .store
        .get_flake_history()
        .await
        .unwrap()
        .is_empty());
    assert!(empty_env
        .store
        .compute_referrers(&snow_one)
        .await
        .unwrap()
        .is_empty());
    assert!(empty_env.store.live_snow_paths().await.unwrap().is_empty());
}

#[tokio::test]
async fn derive_object_cascade_multi_step_parent_id_chain() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_v1 = upload_blob(&env, b"chain leaf v1").await;
    let leaf_manifest_v1 = manifest_with_blob("chain-leaf-v1", &blob_v1, 13);
    let leaf_v1 = put_manifest(&env, &leaf_manifest_v1).await;
    let root_v1 = put_manifest(
        &env,
        &manifest_with_refs("chain-root-v1", &[("leaf", &leaf_v1)]),
    )
    .await;

    let tree_v1 = make_tree(
        "chain-main",
        "main",
        &[("/root", &root_v1)],
        TreeCompression::None,
    );
    let tree_v1_key = env.store.put_tree(&tree_v1).await.unwrap().tree_key;
    let flake1 = env
        .store
        .pin_tree("main", 0, tree_v1_key.clone())
        .await
        .unwrap();
    assert_eq!(flake1.generation, 1);

    let blob_v2 = upload_blob(&env, b"chain leaf v2").await;
    let leaf_manifest_v2 = manifest_with_blob("chain-leaf-v2", &blob_v2, 13);
    let leaf_v2 = leaf_manifest_v2.snow_path().unwrap();
    let cascade_v2 = env
        .store
        .derive_object_cascade(&leaf_v1, &leaf_manifest_v2, 1, Some(&["main".to_string()]))
        .await
        .unwrap();
    assert_eq!(cascade_v2.flake.generation, 2);
    let tree_v2_key = cascade_v2.updated_trees["main"].clone();
    assert_ne!(tree_v2_key, tree_v1_key);
    let tree_v2 = env.store.get_tree(&tree_v2_key).await.unwrap();
    assert_eq!(
        tree_v2.header.parent_id,
        Some(tree_v1_key.as_str().to_string())
    );
    assert_ne!(
        tree_v2.header.parent_id,
        Some(tree_v2.header.id.clone()),
        "derived snapshot must not self-reference its tree id"
    );

    let blob_v3 = upload_blob(&env, b"chain leaf v3").await;
    let leaf_manifest_v3 = manifest_with_blob("chain-leaf-v3", &blob_v3, 13);
    let cascade_v3 = env
        .store
        .derive_object_cascade(&leaf_v2, &leaf_manifest_v3, 2, Some(&["main".to_string()]))
        .await
        .unwrap();
    assert_eq!(cascade_v3.flake.generation, 3);
    let tree_v3_key = cascade_v3.updated_trees["main"].clone();
    assert_ne!(tree_v3_key, tree_v2_key);
    let tree_v3 = env.store.get_tree(&tree_v3_key).await.unwrap();
    assert_eq!(
        tree_v3.header.parent_id,
        Some(tree_v2_key.as_str().to_string())
    );
    assert_ne!(
        tree_v3.header.parent_id,
        Some(tree_v3.header.id.clone()),
        "derived snapshot must not self-reference its tree id"
    );
    assert_eq!(
        tree_v2.header.parent_id.as_deref(),
        Some(tree_v1_key.as_str())
    );
    assert_eq!(
        tree_v3.header.parent_id.as_deref(),
        Some(tree_v2_key.as_str())
    );
}

#[tokio::test]
async fn missing_active_flake_with_history_refuses_implicit_reinitialization() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_data = b"flake history guard blob";
    let blob_key = upload_blob(&env, blob_data).await;
    let snow_one = put_manifest(
        &env,
        &manifest_with_blob("guard-one", &blob_key, blob_data.len() as u64),
    )
    .await;
    let snow_two = put_manifest(
        &env,
        &manifest_with_blob("guard-two", &blob_key, blob_data.len() as u64),
    )
    .await;

    let flake = env.store.pin_object(snow_one, 0).await.unwrap();
    assert_eq!(flake.generation, 1);
    let history: Vec<String> = env
        .memory
        .keys()
        .into_iter()
        .filter(|key| key.starts_with(FLAKE_HISTORY_PREFIX))
        .collect();
    assert!(!history.is_empty());

    env.memory.delete_object(ACTIVE_FLAKE_KEY).await.unwrap();
    let result = env.store.pin_object(snow_two, 0).await;
    assert!(matches!(result, Err(StorageError::MissingActiveFlake(_))));
    assert!(!env.memory.contains(ACTIVE_FLAKE_KEY));
    for key in &history {
        assert!(env.memory.contains(key));
    }
}

#[tokio::test]
async fn missing_active_flake_with_history_deleted_fails_closed_for_all_paths() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_data = b"missing active flake without history";
    let blob_key = upload_blob(&env, blob_data).await;
    let snow_one = put_manifest(
        &env,
        &manifest_with_blob("no-history-one", &blob_key, blob_data.len() as u64),
    )
    .await;
    let tree_key = env
        .store
        .put_tree(&make_tree(
            "no-history-tree",
            "main",
            &[("/x", &snow_one)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store
        .pin_tree("main", 0, tree_key.clone())
        .await
        .unwrap();
    let snow_two = put_manifest(
        &env,
        &manifest_with_blob("no-history-two", &blob_key, blob_data.len() as u64),
    )
    .await;
    env.store.pin_object(snow_two, 1).await.unwrap();

    let history: Vec<String> = env
        .memory
        .keys()
        .into_iter()
        .filter(|key| key.starts_with(FLAKE_HISTORY_PREFIX))
        .collect();
    assert!(!history.is_empty());
    env.memory.delete_object(ACTIVE_FLAKE_KEY).await.unwrap();
    for key in &history {
        env.memory.delete_object(key).await.unwrap();
    }
    assert!(!env.memory.contains(ACTIVE_FLAKE_KEY));
    assert!(env
        .memory
        .keys()
        .iter()
        .all(|key| !key.starts_with(FLAKE_HISTORY_PREFIX)));
    // Only blobs/, meta/objects/, and meta/trees/ remain.
    assert!(env.memory.contains(blob_key.s3_key()));
    assert!(env.memory.contains(snow_one.s3_key()));
    assert!(env.memory.contains(tree_key.as_str()));

    assert!(matches!(
        env.store.get_flake().await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(matches!(
        env.store.get_flake_history().await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(matches!(
        env.store.compute_referrers(&snow_one).await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(matches!(
        env.store.live_snow_paths().await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(matches!(
        env.store.pin_object(snow_one.clone(), 0).await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(matches!(
        env.store.gc(GcOptions::default()).await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    assert!(matches!(
        env.store.scrub().await,
        Err(StorageError::MissingActiveFlake(_))
    ));
    let new_blob_data = b"new blob must fail closed";
    let new_blob_key = BlobKey::from_bytes(new_blob_data);
    assert!(matches!(
        env.store
            .put_blob_with_key(&new_blob_key, Bytes::from_static(new_blob_data))
            .await,
        Err(StorageError::MissingActiveFlake(_))
    ));
}

#[tokio::test]
async fn brand_new_empty_archive_initializes_generation_zero_flake_on_first_admission() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let (empty_flake, empty_etag) = env.store.get_flake().await.unwrap();
    assert_eq!(empty_flake.generation, 0);
    assert!(empty_flake.pinned_trees.is_empty());
    assert!(empty_flake.pinned_objects.is_empty());
    assert!(empty_etag.is_none());
    assert!(!env.memory.contains(ACTIVE_FLAKE_KEY));

    let blob_data = b"first archive admission blob";
    let blob_key = upload_blob(&env, blob_data).await;
    assert!(env.memory.contains(ACTIVE_FLAKE_KEY));
    let raw = env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap();
    let persisted = SnowFlake::from_bytes(&raw).unwrap();
    assert_eq!(persisted.generation, 0);
    assert!(persisted.pinned_trees.is_empty());
    assert!(persisted.pinned_objects.is_empty());
    assert_eq!(persisted.updated_at, base_time());

    let snow_path = put_manifest(
        &env,
        &manifest_with_blob("first-admission", &blob_key, blob_data.len() as u64),
    )
    .await;
    let tree_key = env
        .store
        .put_tree(&make_tree(
            "first-admission-tree",
            "main",
            &[("/first", &snow_path)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    let flake = env.store.pin_tree("main", 0, tree_key).await.unwrap();
    assert_eq!(flake.generation, 1);
    assert!(flake.pinned_trees.contains_key("main"));
}

struct ChunkSplittingStore {
    inner: MemoryObjectStore,
    chunk_size: usize,
}

impl ObjectStore for ChunkSplittingStore {
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move { ObjectStore::ensure_bucket(&self.inner).await })
    }

    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move { ObjectStore::put_object(&self.inner, req).await })
    }

    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move { ObjectStore::put_object_stream(&self.inner, req).await })
    }

    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>> {
        Box::pin(async move { ObjectStore::get_object(&self.inner, key).await })
    }

    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>> {
        Box::pin(async move {
            let response = ObjectStore::get_object_stream(&self.inner, key).await?;
            let content_length = response.content_length;
            let etag = response.etag;
            let last_modified = response.last_modified;
            let mut inner_body = response.body;
            let mut bytes = Vec::new();
            while let Some(chunk) = inner_body.next().await {
                bytes.extend_from_slice(&chunk?);
            }
            let chunks: Vec<StorageResult<Bytes>> = bytes
                .chunks(self.chunk_size.max(1))
                .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
                .collect();
            let body: ByteStream = Box::pin(stream::iter(chunks));
            Ok(GetObjectStreamResponse {
                body,
                content_length,
                etag,
                last_modified,
            })
        })
    }

    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>> {
        Box::pin(async move { ObjectStore::head_object(&self.inner, key).await })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move { ObjectStore::delete_object(&self.inner, key).await })
    }

    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>> {
        Box::pin(async move { ObjectStore::list_objects(&self.inner, prefix).await })
    }

    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>> {
        Box::pin(async move { ObjectStore::capabilities(&self.inner).await })
    }
}

#[tokio::test]
async fn corrupted_blob_stream_withholds_final_chunk_until_digest_verified() {
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new().with_clock(clock.clock());
    let chunked = Arc::new(ChunkSplittingStore {
        inner: memory.clone(),
        chunk_size: 4,
    });
    let store = SnowStore::new_with_clock(
        chunked,
        GcConfig {
            grace_period_secs: 100,
        },
        FlakeConfig {
            history_retention: 20,
        },
        ConditionalWriteMode::Auto,
        clock.clock(),
    );
    let data = b"multi-chunk blob data for withholding test";
    let key = BlobKey::from_bytes(data);
    store
        .put_blob_with_key(&key, Bytes::copy_from_slice(data))
        .await
        .unwrap();

    // Clean multi-chunk read verifies and emits every byte.
    let (mut stream, content_length) = store.get_blob_stream(&key).await.unwrap();
    let mut clean = Vec::new();
    while let Some(chunk) = stream.next().await {
        clean.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(clean, data);
    assert_eq!(content_length, Some(data.len() as u64));

    // Corrupt the blob while preserving its length so Content-Length still
    // advertises the full body.
    let mut corrupted = data.to_vec();
    corrupted[data.len() - 1] ^= 0xff;
    memory.corrupt_raw_bytes(key.s3_key(), &corrupted).unwrap();

    let (mut stream, content_length) = store.get_blob_stream(&key).await.unwrap();
    let content_length = content_length.expect("content length");
    let mut yielded = 0u64;
    let mut saw_mismatch = false;
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(bytes) => yielded += bytes.len() as u64,
            Err(StorageError::IntegrityMismatch { .. }) => saw_mismatch = true,
            Err(other) => panic!("unexpected stream error: {other}"),
        }
    }
    assert!(saw_mismatch);
    assert!(
        yielded < content_length,
        "corrupted stream yielded {yielded} of {content_length} bytes before error"
    );
}

#[derive(Clone)]
struct RecordingStore {
    inner: MemoryObjectStore,
    put_keys: Arc<Mutex<Vec<String>>>,
}

impl RecordingStore {
    fn new(inner: MemoryObjectStore) -> Self {
        Self {
            inner,
            put_keys: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn recorded_keys(&self) -> Vec<String> {
        self.put_keys.lock().expect("record lock poisoned").clone()
    }
}

impl ObjectStore for RecordingStore {
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move { ObjectStore::ensure_bucket(&self.inner).await })
    }

    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move {
            self.put_keys
                .lock()
                .expect("record lock poisoned")
                .push(req.key.clone());
            ObjectStore::put_object(&self.inner, req).await
        })
    }

    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move {
            self.put_keys
                .lock()
                .expect("record lock poisoned")
                .push(req.key.clone());
            ObjectStore::put_object_stream(&self.inner, req).await
        })
    }

    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>> {
        Box::pin(async move { ObjectStore::get_object(&self.inner, key).await })
    }

    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>> {
        Box::pin(async move { ObjectStore::get_object_stream(&self.inner, key).await })
    }

    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>> {
        Box::pin(async move { ObjectStore::head_object(&self.inner, key).await })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move { ObjectStore::delete_object(&self.inner, key).await })
    }

    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>> {
        Box::pin(async move { ObjectStore::list_objects(&self.inner, prefix).await })
    }

    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>> {
        Box::pin(async move { ObjectStore::capabilities(&self.inner).await })
    }
}

fn recording_env(
    stage_chunk_bytes: usize,
) -> (Arc<RecordingStore>, MemoryObjectStore, SnowStore, TestClock) {
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new().with_clock(clock.clock());
    let recording = Arc::new(RecordingStore::new(memory.clone()));
    let store = SnowStore::new_with_clock(
        recording.clone(),
        GcConfig {
            grace_period_secs: 100,
        },
        FlakeConfig {
            history_retention: 20,
        },
        ConditionalWriteMode::Auto,
        clock.clock(),
    )
    .with_stage_chunk_bytes(stage_chunk_bytes);
    (recording, memory, store, clock)
}

fn staging_part_keys(keys: &[String]) -> Vec<String> {
    keys.iter()
        .filter(|key| key.starts_with(UPLOADS_PREFIX) && key.contains("/part-"))
        .cloned()
        .collect()
}

fn has_uploads_key(memory: &MemoryObjectStore) -> bool {
    memory
        .keys()
        .iter()
        .any(|key| key.starts_with(UPLOADS_PREFIX))
}

fn has_blobs_key(memory: &MemoryObjectStore) -> bool {
    memory
        .keys()
        .iter()
        .any(|key| key.starts_with(BLOBS_PREFIX))
}

#[tokio::test]
async fn streaming_upload_uses_s3_uploads_parts_and_inline_fast_path() {
    let (recording, memory, store, _clock) = recording_env(1024);

    // Fast path: payloads <= stage_chunk_bytes stay inline (zero .uploads/).
    let small_data = b"small inline payload";
    let small = store
        .put_blob_stream_bounded(
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from_static(
                small_data,
            ))]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(small.blob_key, BlobKey::from_bytes(small_data));
    assert!(!small.deduplicated);
    let recorded_after_small = recording.recorded_keys();
    assert!(
        staging_part_keys(&recorded_after_small).is_empty(),
        "inline upload must not stage S3 parts"
    );
    assert!(
        recorded_after_small
            .iter()
            .all(|key| key.starts_with(BLOBS_PREFIX) || key == ACTIVE_FLAKE_KEY),
        "unexpected keys for inline upload: {recorded_after_small:?}"
    );
    assert!(!has_uploads_key(&memory));

    // Large payload: staged in .uploads/<uuid>/part-* S3 objects, cleaned up
    // after commit, and readable through the normal verified blob path.
    let data: Vec<u8> = (0..5000).map(|index| (index % 251) as u8).collect();
    let key = BlobKey::from_bytes(&data);
    let result = store
        .put_blob_stream_bounded(
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from(data.clone()))]),
            None,
        )
        .await
        .unwrap();
    assert_eq!(result.blob_key, key);
    assert_eq!(result.size, data.len() as u64);
    assert!(!result.deduplicated);
    let recorded = recording.recorded_keys();
    let parts = staging_part_keys(&recorded);
    assert_eq!(
        parts.len(),
        5,
        "expected 5 staged parts for 5000 bytes with 1024-byte chunks"
    );
    assert!(parts.iter().all(|part| part.starts_with(".uploads/")));
    assert!(!has_uploads_key(&memory));
    assert_eq!(store.get_blob(&key).await.unwrap(), Bytes::from(data));

    // Streaming with a known key also stages parts, then dedups and cleans up.
    let key_data: Vec<u8> = (0..5000).map(|index| ((index * 7) % 253) as u8).collect();
    let key_data_blob = BlobKey::from_bytes(&key_data);
    let first = store
        .put_blob_with_key_stream(
            &key_data_blob,
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from(
                key_data.clone(),
            ))]),
            None,
        )
        .await
        .unwrap();
    assert!(!first.deduplicated);
    assert_eq!(first.size, key_data.len() as u64);
    assert!(!has_uploads_key(&memory));

    let before_dedup = recording.recorded_keys().len();
    let dedup = store
        .put_blob_with_key_stream(
            &key_data_blob,
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from(
                key_data.clone(),
            ))]),
            None,
        )
        .await
        .unwrap();
    assert!(dedup.deduplicated);
    let dedup_parts = staging_part_keys(&recording.recorded_keys()[before_dedup..]);
    assert_eq!(dedup_parts.len(), 5);
    assert!(!has_uploads_key(&memory));
    assert_eq!(
        store.get_blob(&key_data_blob).await.unwrap(),
        Bytes::from(key_data)
    );

    // Bounded streaming dedup on the already-committed blob also cleans parts.
    let before_bounded_dedup = recording.recorded_keys().len();
    let bounded_dedup = store
        .put_blob_stream_bounded(
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from(
                (0..5000)
                    .map(|index| (index % 251) as u8)
                    .collect::<Vec<u8>>(),
            ))]),
            None,
        )
        .await
        .unwrap();
    assert!(bounded_dedup.deduplicated);
    let bounded_parts = staging_part_keys(&recording.recorded_keys()[before_bounded_dedup..]);
    assert_eq!(bounded_parts.len(), 5);
    assert!(!has_uploads_key(&memory));
}

#[tokio::test]
async fn staging_failures_clean_up_uploads_parts() {
    let (recording, memory, store, _clock) = recording_env(1024);
    let data: Vec<u8> = (0..5000).map(|index| (index % 249) as u8).collect();

    // Hash mismatch on PUT: staged parts are created then cleaned up, and no
    // blob object is written.
    let wrong_key = BlobKey::from_bytes(b"different data");
    let mismatch = store
        .put_blob_with_key_stream(
            &wrong_key,
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from(data.clone()))]),
            None,
        )
        .await;
    assert!(matches!(
        mismatch,
        Err(StorageError::UploadDigestMismatch { .. })
    ));
    assert_eq!(staging_part_keys(&recording.recorded_keys()).len(), 5);
    assert!(!has_uploads_key(&memory));
    assert!(!has_blobs_key(&memory));
    assert!(!memory.contains(wrong_key.s3_key()));

    // PayloadTooLarge after at least one part has been flushed: cleanup runs.
    let parts_before = staging_part_keys(&recording.recorded_keys()).len();
    let too_large = store
        .put_blob_stream_bounded(
            stream::iter(vec![
                Ok::<Bytes, StorageError>(Bytes::from(vec![b'a'; 1000])),
                Ok::<Bytes, StorageError>(Bytes::from(vec![b'b'; 1000])),
                Ok::<Bytes, StorageError>(Bytes::from(vec![b'c'; 1000])),
            ]),
            Some(2500),
        )
        .await;
    assert!(matches!(
        too_large,
        Err(StorageError::PayloadTooLarge { limit: 2500 })
    ));
    let parts_after = staging_part_keys(&recording.recorded_keys()).len();
    assert!(
        parts_after > parts_before,
        "PayloadTooLarge should occur after staging at least one part"
    );
    assert!(!has_uploads_key(&memory));
    assert!(!has_blobs_key(&memory));

    // Stream read error after a part has been flushed: cleanup runs.
    let parts_before_error = staging_part_keys(&recording.recorded_keys()).len();
    let failing_stream = stream::iter(vec![
        Ok(Bytes::from(vec![b'x'; 2000])),
        Err(StorageError::Http("stream failed".to_string())),
    ]);
    let stream_error = store.put_blob_stream_bounded(failing_stream, None).await;
    assert!(matches!(stream_error, Err(StorageError::Http(_))));
    let parts_after_error = staging_part_keys(&recording.recorded_keys()).len();
    assert!(parts_after_error > parts_before_error);
    assert!(!has_uploads_key(&memory));
    assert!(!has_blobs_key(&memory));
}

#[tokio::test]
async fn forged_manifest_name_and_non_canonical_bytes_rejected_on_read() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_key = upload_blob(&env, b"forged manifest blob").await;
    let manifest = manifest_with_blob("real-name", &blob_key, 20);
    let real = put_manifest(&env, &manifest).await;

    // A forged SnowPath with the same digest but a different name suffix is
    // rejected when reading the manifest bytes stored under its S3 key.
    let forged = SnowPath::new(real.digest().clone(), "forged-name").unwrap();
    env.memory
        .put_object(PutObjectRequest {
            key: forged.s3_key(),
            body: Bytes::from(manifest.canonical_bytes().unwrap()),
            content_type: Some("application/json".to_string()),
            checksum_sha256_b64: None,
            condition: PutCondition::Unconditional,
        })
        .await
        .unwrap();
    let forged_result = env.store.get_manifest(&forged).await;
    assert!(matches!(
        forged_result,
        Err(StorageError::IntegrityMismatch { .. })
    ));

    // Non-canonical persisted manifest bytes are also rejected even when the
    // digest and embedded name are internally consistent.
    let pretty = serde_json::to_vec_pretty(&manifest).unwrap();
    let pretty_digest = Sha256Hex::from_bytes(&pretty);
    let non_canonical = SnowPath::new(pretty_digest, "real-name").unwrap();
    env.memory
        .put_object(PutObjectRequest {
            key: non_canonical.s3_key(),
            body: Bytes::from(pretty),
            content_type: Some("application/json".to_string()),
            checksum_sha256_b64: None,
            condition: PutCondition::Unconditional,
        })
        .await
        .unwrap();
    let non_canonical_result = env.store.get_manifest(&non_canonical).await;
    assert!(matches!(
        non_canonical_result,
        Err(StorageError::IntegrityMismatch { .. })
    ));

    // The genuine manifest still reads cleanly.
    assert_eq!(env.store.get_manifest(&real).await.unwrap(), manifest);
}

#[tokio::test]
async fn derive_object_cascade_rewrites_dag_trees_and_direct_pins_atomically() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_v1 = upload_blob(&env, b"leaf v1").await;
    let leaf_manifest_v1 = manifest_with_blob("leaf-v1", &blob_v1, 7);
    let leaf_v1 = put_manifest(&env, &leaf_manifest_v1).await;
    let mid_manifest_v1 = manifest_with_refs("mid-v1", &[("leaf", &leaf_v1)]);
    let mid_v1 = put_manifest(&env, &mid_manifest_v1).await;
    let root_manifest_v1 = manifest_with_refs("root-v1", &[("mid", &mid_v1)]);
    let root_v1 = put_manifest(&env, &root_manifest_v1).await;

    let old_tree = make_tree(
        "tree-main",
        "main",
        &[("/root", &root_v1)],
        TreeCompression::None,
    );
    let old_tree_key = env.store.put_tree(&old_tree).await.unwrap().tree_key;
    let flake1 = env
        .store
        .pin_tree("main", 0, old_tree_key.clone())
        .await
        .unwrap();
    assert_eq!(flake1.generation, 1);
    let flake2 = env.store.pin_object(leaf_v1.clone(), 1).await.unwrap();
    assert_eq!(flake2.generation, 2);

    let blob_v2 = upload_blob(&env, b"leaf v2 updated").await;
    let leaf_manifest_v2 = manifest_with_blob("leaf-v2", &blob_v2, 15);
    let new_leaf = leaf_manifest_v2.snow_path().unwrap();
    let result = env
        .store
        .derive_object_cascade(&leaf_v1, &leaf_manifest_v2, 2, None)
        .await
        .unwrap();

    assert_eq!(result.old_path, leaf_v1);
    assert_eq!(result.new_path, new_leaf);
    assert_eq!(result.derived_objects.len(), 2);
    assert!(result.derived_objects.contains_key(&mid_v1));
    assert!(result.derived_objects.contains_key(&root_v1));
    assert!(!result.derived_objects.contains_key(&leaf_v1));
    let new_mid = result.derived_objects[&mid_v1].clone();
    let new_root = result.derived_objects[&root_v1].clone();

    assert_eq!(result.updated_trees.len(), 1);
    let new_tree_key = result.updated_trees["main"].clone();
    assert_ne!(new_tree_key, old_tree_key);
    assert_eq!(result.flake.generation, 3);
    assert_eq!(result.flake.pinned_trees["main"].generation, 3);
    assert_eq!(result.flake.pinned_trees["main"].tree_key, new_tree_key);
    assert_eq!(
        result.flake.pinned_trees["main"]
            .history
            .iter()
            .map(|entry| entry.generation)
            .collect::<Vec<_>>(),
        vec![1, 3]
    );
    assert!(result.flake.pinned_objects.contains_key(&new_leaf));
    assert!(!result.flake.pinned_objects.contains_key(&leaf_v1));
    let (stored_flake, _) = env.store.get_flake().await.unwrap();
    assert_eq!(stored_flake, result.flake);

    let new_tree = env.store.get_tree(&new_tree_key).await.unwrap();
    assert_eq!(new_tree.header.id, "tree-main");
    assert_eq!(new_tree.header.name, "main");
    assert_eq!(
        new_tree.header.parent_id.as_deref(),
        Some(old_tree_key.as_str())
    );
    assert_eq!(new_tree.header.timestamp, base_time());
    assert_eq!(new_tree.header.compression, TreeCompression::None);
    assert_eq!(new_tree.entries.get("/root"), Some(&new_root));

    assert_eq!(
        env.store.get_manifest(&new_leaf).await.unwrap(),
        leaf_manifest_v2
    );
    assert_eq!(
        env.store
            .get_manifest(&new_mid)
            .await
            .unwrap()
            .references
            .get("leaf"),
        Some(&new_leaf)
    );
    assert_eq!(
        env.store
            .get_manifest(&new_root)
            .await
            .unwrap()
            .references
            .get("mid"),
        Some(&new_mid)
    );

    // Old history remains intact for rollback.
    let historical2 = env
        .store
        .get_historical_flake(&result.flake.history[1].flake_key)
        .await
        .unwrap();
    assert_eq!(historical2.generation, 2);
    assert_eq!(historical2.pinned_trees["main"].tree_key, old_tree_key);
    assert!(historical2.pinned_objects.contains_key(&leaf_v1));
    assert_eq!(env.store.get_tree(&old_tree_key).await.unwrap(), old_tree);
    assert_eq!(
        env.store.get_manifest(&leaf_v1).await.unwrap(),
        leaf_manifest_v1
    );

    // The derived graph passes full integrity scrub and GC without deletions.
    let scrub_report = env.store.scrub().await.unwrap();
    assert!(scrub_report.ok);
    assert!(scrub_report.corrupted.is_empty());
    env.clock.advance_secs(1_000);
    let gc_report = env.store.gc(GcOptions::default()).await.unwrap();
    assert!(
        gc_report.deleted_keys.is_empty(),
        "unexpected GC deletions: {:?}",
        gc_report.deleted_keys
    );

    // Rollback to generation 2 restores the old tree and direct pin.
    let rolled_back = env.store.rollback_flake(3, 2).await.unwrap();
    assert_eq!(rolled_back.generation, 4);
    assert_eq!(rolled_back.pinned_trees["main"].tree_key, old_tree_key);
    assert!(rolled_back.pinned_objects.contains_key(&leaf_v1));
    assert!(!rolled_back.pinned_objects.contains_key(&new_leaf));
}

#[tokio::test]
async fn derive_object_cascade_scoping_idempotence_and_conflicts() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_v1 = upload_blob(&env, b"scope leaf v1").await;
    let leaf_manifest_v1 = manifest_with_blob("scope-leaf-v1", &blob_v1, 13);
    let leaf_v1 = put_manifest(&env, &leaf_manifest_v1).await;
    let mid_v1 = put_manifest(
        &env,
        &manifest_with_refs("scope-mid-v1", &[("leaf", &leaf_v1)]),
    )
    .await;
    let root_v1 = put_manifest(
        &env,
        &manifest_with_refs("scope-root-v1", &[("mid", &mid_v1)]),
    )
    .await;

    let main_tree_key = env
        .store
        .put_tree(&make_tree(
            "scope-main",
            "main",
            &[("/root", &root_v1)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    let other_tree_key = env
        .store
        .put_tree(&make_tree(
            "scope-other",
            "other",
            &[("/leaf", &leaf_v1)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store
        .pin_tree("main", 0, main_tree_key.clone())
        .await
        .unwrap();
    env.store
        .pin_tree("other", 1, other_tree_key.clone())
        .await
        .unwrap();
    env.store.pin_object(mid_v1.clone(), 2).await.unwrap();

    let blob_v2 = upload_blob(&env, b"scope leaf v2").await;
    let leaf_manifest_v2 = manifest_with_blob("scope-leaf-v2", &blob_v2, 13);
    let new_leaf = leaf_manifest_v2.snow_path().unwrap();
    let scoped = env
        .store
        .derive_object_cascade(&leaf_v1, &leaf_manifest_v2, 3, Some(&["main".to_string()]))
        .await
        .unwrap();
    assert_eq!(scoped.flake.generation, 4);
    assert_eq!(scoped.updated_trees.len(), 1);
    assert!(scoped.updated_trees.contains_key("main"));
    assert!(!scoped.updated_trees.contains_key("other"));
    assert_eq!(scoped.derived_objects.len(), 2);
    assert_eq!(scoped.flake.pinned_trees["other"].tree_key, other_tree_key);
    assert_eq!(scoped.flake.pinned_trees["other"].generation, 2);
    assert_eq!(
        scoped.flake.pinned_objects.get(&mid_v1),
        Some(&snowstor_core::PinnedObject {
            pinned_at: base_time(),
        })
    );
    assert!(!scoped.flake.pinned_objects.contains_key(&new_leaf));

    // Re-deriving an unchanged manifest is an idempotent no-op.
    let noop = env
        .store
        .derive_object_cascade(&new_leaf, &leaf_manifest_v2, 4, Some(&["main".to_string()]))
        .await
        .unwrap();
    assert_eq!(noop.old_path, new_leaf);
    assert_eq!(noop.new_path, new_leaf);
    assert!(noop.derived_objects.is_empty());
    assert!(noop.updated_trees.is_empty());
    assert_eq!(noop.flake.generation, 4);

    // Stale expected generation fails before mutating the active flake.
    let flake_before = env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap();
    let conflict = env
        .store
        .derive_object_cascade(&new_leaf, &leaf_manifest_v2, 3, Some(&["main".to_string()]))
        .await;
    assert!(matches!(
        conflict,
        Err(StorageError::GenerationConflict {
            expected: 3,
            actual: 4
        })
    ));
    assert_eq!(
        env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap(),
        flake_before
    );

    // Unknown tree_ids and unreachable old paths fail cleanly.
    let missing_tree = env
        .store
        .derive_object_cascade(
            &new_leaf,
            &leaf_manifest_v2,
            4,
            Some(&["does-not-exist".to_string()]),
        )
        .await;
    assert!(matches!(missing_tree, Err(StorageError::NotFound(_))));
    let stale_old_path = env
        .store
        .derive_object_cascade(&leaf_v1, &leaf_manifest_v2, 4, Some(&["main".to_string()]))
        .await;
    assert!(matches!(stale_old_path, Err(StorageError::NotFound(_))));
    assert_eq!(
        env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap(),
        flake_before
    );
}

#[tokio::test]
async fn pinned_tree_history_is_bounded_by_retention() {
    let env = TestEnv::new(100, 2, ConditionalWriteMode::Auto);
    let blob_key = upload_blob(&env, b"bounded history blob").await;
    let snow = put_manifest(&env, &manifest_with_blob("bounded", &blob_key, 20)).await;
    let tree_key = env
        .store
        .put_tree(&make_tree(
            "bounded-tree",
            "main",
            &[("/bounded", &snow)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;

    let mut flake = env
        .store
        .pin_tree("main", 0, tree_key.clone())
        .await
        .unwrap();
    assert_eq!(flake.pinned_trees["main"].history.len(), 1);
    for generation in 1..=4u64 {
        flake = env
            .store
            .pin_tree("main", generation, tree_key.clone())
            .await
            .unwrap();
    }
    assert_eq!(flake.generation, 5);
    let history = &flake.pinned_trees["main"].history;
    assert_eq!(history.len(), 2);
    assert_eq!(
        history
            .iter()
            .map(|entry| entry.generation)
            .collect::<Vec<_>>(),
        vec![4, 5]
    );
    assert_eq!(flake.pinned_trees["main"].tree_key, tree_key);

    // Retention 0 clears pinned history while keeping the active tree key.
    let zero_env = TestEnv::new(100, 0, ConditionalWriteMode::Auto);
    let zero_blob = upload_blob(&zero_env, b"zero history blob").await;
    let zero_snow = put_manifest(&zero_env, &manifest_with_blob("zero", &zero_blob, 17)).await;
    let zero_tree_key = zero_env
        .store
        .put_tree(&make_tree(
            "zero-tree",
            "main",
            &[("/zero", &zero_snow)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    let zero_flake = zero_env
        .store
        .pin_tree("main", 0, zero_tree_key.clone())
        .await
        .unwrap();
    assert_eq!(zero_flake.generation, 1);
    assert_eq!(zero_flake.pinned_trees["main"].tree_key, zero_tree_key);
    assert!(zero_flake.pinned_trees["main"].history.is_empty());
    assert!(zero_flake.history.is_empty());
    let (reloaded, _) = zero_env.store.get_flake().await.unwrap();
    assert_eq!(reloaded, zero_flake);
}

#[tokio::test]
async fn memory_test_helpers_return_not_found_for_missing_keys() {
    let memory = MemoryObjectStore::new();
    assert!(matches!(
        memory.corrupt_raw_bytes("missing", b"x"),
        Err(StorageError::NotFound(_))
    ));
    assert!(matches!(
        memory.set_last_modified("missing", base_time()),
        Err(StorageError::NotFound(_))
    ));
}

#[derive(Clone)]
struct MutatingPartStore {
    inner: MemoryObjectStore,
    mutated: Arc<Mutex<bool>>,
}

impl MutatingPartStore {
    fn new(inner: MemoryObjectStore) -> Self {
        Self {
            inner,
            mutated: Arc::new(Mutex::new(false)),
        }
    }
}

impl ObjectStore for MutatingPartStore {
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move { ObjectStore::ensure_bucket(&self.inner).await })
    }

    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move { ObjectStore::put_object(&self.inner, req).await })
    }

    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move {
            if req.key.starts_with(BLOBS_PREFIX) {
                let should_mutate = {
                    let mut mutated = self.mutated.lock().expect("mutate lock poisoned");
                    if *mutated {
                        false
                    } else {
                        *mutated = true;
                        true
                    }
                };
                if should_mutate {
                    let part_key = self
                        .inner
                        .keys()
                        .into_iter()
                        .find(|key| key.starts_with(UPLOADS_PREFIX) && key.contains("/part-"))
                        .expect("staged part should exist before replay");
                    let mut bytes = self
                        .inner
                        .raw_bytes(&part_key)
                        .expect("staged part bytes")
                        .to_vec();
                    bytes[0] ^= 0xFF;
                    self.inner.corrupt_raw_bytes(&part_key, bytes).unwrap();
                }
            }
            ObjectStore::put_object_stream(&self.inner, req).await
        })
    }

    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>> {
        Box::pin(async move { ObjectStore::get_object(&self.inner, key).await })
    }

    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>> {
        Box::pin(async move { ObjectStore::get_object_stream(&self.inner, key).await })
    }

    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>> {
        Box::pin(async move { ObjectStore::head_object(&self.inner, key).await })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move { ObjectStore::delete_object(&self.inner, key).await })
    }

    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>> {
        Box::pin(async move { ObjectStore::list_objects(&self.inner, prefix).await })
    }

    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>> {
        Box::pin(async move { ObjectStore::capabilities(&self.inner).await })
    }
}

#[tokio::test]
async fn staged_part_mutation_during_replay_fails_with_integrity_mismatch() {
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new().with_clock(clock.clock());
    let backend = Arc::new(MutatingPartStore::new(memory.clone()));
    let store = SnowStore::new_with_clock(
        backend,
        GcConfig {
            grace_period_secs: 100,
        },
        FlakeConfig {
            history_retention: 20,
        },
        ConditionalWriteMode::Auto,
        clock.clock(),
    )
    .with_stage_chunk_bytes(1024);

    let data: Vec<u8> = (0..5000).map(|index| (index % 251) as u8).collect();
    let key = BlobKey::from_bytes(&data);
    let result = store
        .put_blob_stream_bounded(
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from(data))]),
            None,
        )
        .await;
    let err = result.expect_err("mutated staged part must fail with integrity mismatch");
    match err {
        StorageError::IntegrityMismatch { key, .. } => {
            assert!(
                key.starts_with(".uploads/"),
                "replay verifier must report the corrupted staging part key, got {key:?}"
            );
        }
        other => panic!("unexpected staged part mutation error: {other}"),
    }
    assert!(
        !memory.contains(key.s3_key()),
        "corrupted staged part must not produce a blob object"
    );
    assert!(!has_uploads_key(&memory));
}

#[derive(Clone)]
struct AmbiguousPartPutStore {
    inner: MemoryObjectStore,
    failed: Arc<Mutex<bool>>,
}

impl AmbiguousPartPutStore {
    fn new(inner: MemoryObjectStore) -> Self {
        Self {
            inner,
            failed: Arc::new(Mutex::new(false)),
        }
    }
}

impl ObjectStore for AmbiguousPartPutStore {
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move { ObjectStore::ensure_bucket(&self.inner).await })
    }

    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move {
            let is_part = req.key.starts_with(UPLOADS_PREFIX) && req.key.contains("/part-");
            let should_fail = if is_part {
                let mut failed = self.failed.lock().expect("fail lock poisoned");
                if *failed {
                    false
                } else {
                    *failed = true;
                    true
                }
            } else {
                false
            };
            if should_fail {
                let key = req.key.clone();
                ObjectStore::put_object(&self.inner, req).await?;
                return Err(StorageError::Http(format!(
                    "ambiguous transport failure after persisting {key}"
                )));
            }
            ObjectStore::put_object(&self.inner, req).await
        })
    }

    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move { ObjectStore::put_object_stream(&self.inner, req).await })
    }

    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>> {
        Box::pin(async move { ObjectStore::get_object(&self.inner, key).await })
    }

    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>> {
        Box::pin(async move { ObjectStore::get_object_stream(&self.inner, key).await })
    }

    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>> {
        Box::pin(async move { ObjectStore::head_object(&self.inner, key).await })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move { ObjectStore::delete_object(&self.inner, key).await })
    }

    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>> {
        Box::pin(async move { ObjectStore::list_objects(&self.inner, prefix).await })
    }

    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>> {
        Box::pin(async move { ObjectStore::capabilities(&self.inner).await })
    }
}

#[tokio::test]
async fn ambiguous_staging_part_put_failure_still_cleans_up_persisted_part() {
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new().with_clock(clock.clock());
    let backend = Arc::new(AmbiguousPartPutStore::new(memory.clone()));
    let store = SnowStore::new_with_clock(
        backend,
        GcConfig {
            grace_period_secs: 100,
        },
        FlakeConfig {
            history_retention: 20,
        },
        ConditionalWriteMode::Auto,
        clock.clock(),
    )
    .with_stage_chunk_bytes(1024);

    let data = vec![b'z'; 5000];
    let result = store
        .put_blob_stream_bounded(
            stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from(data))]),
            None,
        )
        .await;
    assert!(matches!(result, Err(StorageError::Http(_))));
    assert!(
        !has_uploads_key(&memory),
        "persisted ambiguous part must be cleaned up: {:?}",
        memory.keys()
    );
    assert!(!has_blobs_key(&memory));
}

#[derive(Clone)]
struct PausingUploadStore {
    inner: MemoryObjectStore,
    paused: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    paused_once: Arc<Mutex<bool>>,
    held_key: Arc<Mutex<Option<String>>>,
}

impl PausingUploadStore {
    fn new(
        inner: MemoryObjectStore,
        paused: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            inner,
            paused,
            release,
            paused_once: Arc::new(Mutex::new(false)),
            held_key: Arc::new(Mutex::new(None)),
        }
    }

    fn held_key(&self) -> String {
        self.held_key
            .lock()
            .expect("held key lock poisoned")
            .clone()
            .expect("held key should be recorded")
    }
}

impl ObjectStore for PausingUploadStore {
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move { ObjectStore::ensure_bucket(&self.inner).await })
    }

    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move {
            let is_part = req.key.starts_with(UPLOADS_PREFIX) && req.key.contains("/part-");
            let should_pause = if is_part {
                let mut paused_once = self.paused_once.lock().expect("pause lock poisoned");
                if *paused_once {
                    false
                } else {
                    *paused_once = true;
                    true
                }
            } else {
                false
            };
            if should_pause {
                let key = req.key.clone();
                let response = ObjectStore::put_object(&self.inner, req).await?;
                *self.held_key.lock().expect("held key lock poisoned") = Some(key);
                self.paused.notify_one();
                self.release.notified().await;
                return Ok(response);
            }
            ObjectStore::put_object(&self.inner, req).await
        })
    }

    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move { ObjectStore::put_object_stream(&self.inner, req).await })
    }

    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>> {
        Box::pin(async move { ObjectStore::get_object(&self.inner, key).await })
    }

    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>> {
        Box::pin(async move { ObjectStore::get_object_stream(&self.inner, key).await })
    }

    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>> {
        Box::pin(async move { ObjectStore::head_object(&self.inner, key).await })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move { ObjectStore::delete_object(&self.inner, key).await })
    }

    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>> {
        Box::pin(async move { ObjectStore::list_objects(&self.inner, prefix).await })
    }

    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>> {
        Box::pin(async move { ObjectStore::capabilities(&self.inner).await })
    }
}

#[derive(Clone)]
struct PausingCleanupStore {
    inner: MemoryObjectStore,
    paused: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
    paused_once: Arc<Mutex<bool>>,
}

impl PausingCleanupStore {
    fn new(
        inner: MemoryObjectStore,
        paused: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    ) -> Self {
        Self {
            inner,
            paused,
            release,
            paused_once: Arc::new(Mutex::new(false)),
        }
    }
}

impl ObjectStore for PausingCleanupStore {
    fn ensure_bucket(&self) -> BoxFuture<'_, StorageResult<()>> {
        Box::pin(async move { ObjectStore::ensure_bucket(&self.inner).await })
    }

    fn put_object(&self, req: PutObjectRequest) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move { ObjectStore::put_object(&self.inner, req).await })
    }

    fn put_object_stream(
        &self,
        req: PutObjectStreamRequest,
    ) -> BoxFuture<'_, StorageResult<PutObjectResponse>> {
        Box::pin(async move { ObjectStore::put_object_stream(&self.inner, req).await })
    }

    fn get_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<GetObjectResponse>> {
        Box::pin(async move { ObjectStore::get_object(&self.inner, key).await })
    }

    fn get_object_stream<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<GetObjectStreamResponse>> {
        Box::pin(async move { ObjectStore::get_object_stream(&self.inner, key).await })
    }

    fn head_object<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, StorageResult<Option<HeadObjectResponse>>> {
        Box::pin(async move { ObjectStore::head_object(&self.inner, key).await })
    }

    fn delete_object<'a>(&'a self, key: &'a str) -> BoxFuture<'a, StorageResult<()>> {
        Box::pin(async move {
            let is_part = key.starts_with(UPLOADS_PREFIX) && key.contains("/part-");
            let should_pause = if is_part {
                let mut paused_once = self.paused_once.lock().expect("pause lock poisoned");
                if *paused_once {
                    false
                } else {
                    *paused_once = true;
                    true
                }
            } else {
                false
            };
            if should_pause {
                self.paused.notify_one();
                self.release.notified().await;
            }
            ObjectStore::delete_object(&self.inner, key).await
        })
    }

    fn list_objects<'a>(
        &'a self,
        prefix: &'a str,
    ) -> BoxFuture<'a, StorageResult<Vec<ObjectSummary>>> {
        Box::pin(async move { ObjectStore::list_objects(&self.inner, prefix).await })
    }

    fn capabilities(&self) -> BoxFuture<'_, StorageResult<S3Capabilities>> {
        Box::pin(async move { ObjectStore::capabilities(&self.inner).await })
    }
}

#[tokio::test]
async fn concurrent_gc_protects_active_upload_parts_even_with_zero_grace() {
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new().with_clock(clock.clock());
    let paused = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let backend = Arc::new(PausingUploadStore::new(
        memory.clone(),
        Arc::clone(&paused),
        Arc::clone(&release),
    ));
    let store = Arc::new(
        SnowStore::new_with_clock(
            backend.clone(),
            GcConfig {
                grace_period_secs: 100,
            },
            FlakeConfig {
                history_retention: 20,
            },
            ConditionalWriteMode::Auto,
            clock.clock(),
        )
        .with_stage_chunk_bytes(1024),
    );

    let stale_key = store.stage_upload(b"stale unrelated upload").await.unwrap();
    assert!(stale_key.starts_with(UPLOADS_PREFIX));

    let data: Vec<u8> = (0..5000).map(|index| (index % 241) as u8).collect();
    let key = BlobKey::from_bytes(&data);
    let expected_data = data.clone();
    let upload_store = Arc::clone(&store);
    let upload_task = tokio::spawn(async move {
        upload_store
            .put_blob_stream_bounded(
                stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from(data))]),
                None,
            )
            .await
    });

    // Wait until the first staged part is persisted and the upload is paused.
    paused.notified().await;
    let held_key = backend.held_key();
    assert!(memory.contains(&held_key));

    let report = store
        .gc(GcOptions {
            grace_period_secs: Some(0),
            ..GcOptions::default()
        })
        .await
        .unwrap();
    assert!(
        report.deleted_keys.contains(&stale_key),
        "stale upload key should be swept: {:?}",
        report.deleted_keys
    );
    assert!(
        !report.deleted_keys.contains(&held_key),
        "active upload part must never be deleted"
    );
    assert!(
        report.skipped_grace_period.contains(&held_key),
        "active upload part should be reported as protected: {:?}",
        report.skipped_grace_period
    );
    assert!(memory.contains(&held_key));
    assert!(!memory.contains(&stale_key));

    release.notify_one();
    let result = upload_task.await.unwrap().unwrap();
    assert_eq!(result.blob_key, key);
    assert!(!has_uploads_key(&memory));
    assert_eq!(
        store.get_blob(&key).await.unwrap(),
        Bytes::from(expected_data)
    );
}

#[tokio::test]
async fn concurrent_zero_grace_gc_during_stage_upload_stream_cleanup_preserves_final_key() {
    let clock = TestClock::new(base_time());
    let memory = MemoryObjectStore::new().with_clock(clock.clock());
    let paused = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let backend = Arc::new(PausingCleanupStore::new(
        memory.clone(),
        Arc::clone(&paused),
        Arc::clone(&release),
    ));
    let store = Arc::new(
        SnowStore::new_with_clock(
            backend,
            GcConfig {
                grace_period_secs: 100,
            },
            FlakeConfig {
                history_retention: 20,
            },
            ConditionalWriteMode::Auto,
            clock.clock(),
        )
        .with_stage_chunk_bytes(1024),
    );

    let stale_key = store
        .stage_upload(b"stale upload before cleanup race")
        .await
        .unwrap();
    assert!(stale_key.starts_with(UPLOADS_PREFIX));

    let data: Vec<u8> = (0..5000).map(|index| (index % 239) as u8).collect();
    let expected_data = data.clone();
    let upload_store = Arc::clone(&store);
    let upload_task = tokio::spawn(async move {
        upload_store
            .stage_upload_stream(stream::iter(vec![Ok::<Bytes, StorageError>(Bytes::from(
                data,
            ))]))
            .await
    });

    // Wait until the final `.uploads/<result-uuid>` key has been written and
    // cleanup of the temporary `.uploads/<staging-uuid>/part-*` objects pauses.
    paused.notified().await;
    let report = store
        .gc(GcOptions {
            grace_period_secs: Some(0),
            ..GcOptions::default()
        })
        .await
        .unwrap();
    assert!(
        report.deleted_keys.contains(&stale_key),
        "stale upload key should be swept: {:?}",
        report.deleted_keys
    );
    let remaining_during_cleanup: Vec<String> = memory
        .keys()
        .into_iter()
        .filter(|key| key.starts_with(UPLOADS_PREFIX))
        .collect();
    assert!(
        remaining_during_cleanup
            .iter()
            .any(|key| key.starts_with(UPLOADS_PREFIX) && !key.contains("/part-")),
        "final staging key must survive concurrent GC during cleanup: {remaining_during_cleanup:?}"
    );

    release.notify_one();
    let final_key = upload_task.await.unwrap().unwrap();
    assert!(final_key.starts_with(UPLOADS_PREFIX));
    assert!(!final_key.contains("/part-"));
    assert!(
        memory.contains(&final_key),
        "newly written final staging key must still exist after GC during cleanup"
    );
    assert!(
        !report.deleted_keys.contains(&final_key),
        "GC must not delete the active final staging key: {:?}",
        report.deleted_keys
    );
    assert!(
        report.skipped_grace_period.contains(&final_key),
        "GC should report the active final staging key as protected: {:?}",
        report.skipped_grace_period
    );
    assert_eq!(
        memory.keys(),
        vec![final_key.clone()],
        "temporary parts must be cleaned up while the final staging key remains"
    );
    assert_eq!(
        memory.raw_bytes(&final_key).unwrap(),
        Bytes::from(expected_data)
    );
}

#[tokio::test]
async fn derive_object_cascade_rejects_missing_sibling_root_blob_without_advancing_flake() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_a_v1 = upload_blob(&env, b"sibling root A v1 blob").await;
    let manifest_a_v1 = manifest_with_blob("sibling-a-v1", &blob_a_v1, 21);
    let path_a_v1 = put_manifest(&env, &manifest_a_v1).await;

    let blob_a_v2 = upload_blob(&env, b"sibling root A v2 blob").await;
    let manifest_a_v2 = manifest_with_blob("sibling-a-v2", &blob_a_v2, 21);
    let path_a_v2 = manifest_a_v2.snow_path().expect("A v2 snow path");
    assert_ne!(path_a_v1, path_a_v2);

    let blob_b = upload_blob(&env, b"sibling root B blob").await;
    let manifest_b = manifest_with_blob("sibling-b", &blob_b, 21);
    let path_b = put_manifest(&env, &manifest_b).await;

    let tree_key = env
        .store
        .put_tree(&make_tree(
            "cascade-sibling-tree",
            "main",
            &[("/a", &path_a_v1), ("/b", &path_b)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    let flake_before = env.store.pin_tree("main", 0, tree_key).await.unwrap();
    assert_eq!(flake_before.generation, 1);
    let flake_bytes_before = env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap();

    // Delete the blob referenced by sibling root B while leaving B's Manifest
    // present in storage.
    env.memory.delete_object(&blob_b.s3_key()).await.unwrap();
    assert!(env.memory.contains(path_b.s3_key()));
    assert!(!env.memory.contains(blob_b.s3_key()));

    let result = env
        .store
        .derive_object_cascade(&path_a_v1, &manifest_a_v2, 1, None)
        .await;
    assert!(
        matches!(result, Err(StorageError::MissingDependency(_))),
        "cascade must reject a broken unaffected sibling root: {result:?}"
    );
    assert_eq!(
        env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap(),
        flake_bytes_before
    );
    let (flake, _etag) = env.store.get_flake().await.unwrap();
    assert_eq!(flake.generation, 1);
    assert_eq!(flake, flake_before);
}

#[tokio::test]
async fn derive_object_cascade_rejects_missing_transitive_blob_without_advancing_flake() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let old_blob = upload_blob(&env, b"old root blob").await;
    let old_manifest = manifest_with_blob("cascade-old", &old_blob, 13);
    let old_path = put_manifest(&env, &old_manifest).await;
    let tree_key = env
        .store
        .put_tree(&make_tree(
            "cascade-missing-blob",
            "main",
            &[("/old", &old_path)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;
    env.store.pin_tree("main", 0, tree_key).await.unwrap();

    let child_blob = upload_blob(&env, b"descendant child blob").await;
    let child_manifest = manifest_with_blob("cascade-child", &child_blob, 22);
    let child_path = put_manifest(&env, &child_manifest).await;

    // Delete the descendant blob referenced by the unpinned child manifest.
    env.memory
        .delete_object(&child_blob.s3_key())
        .await
        .unwrap();

    let replacement = manifest_with_refs("cascade-replacement", &[("child", &child_path)]);
    let flake_before = env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap();
    let result = env
        .store
        .derive_object_cascade(&old_path, &replacement, 1, None)
        .await;
    assert!(matches!(result, Err(StorageError::MissingDependency(_))));
    assert_eq!(
        env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap(),
        flake_before
    );
    let (flake, _) = env.store.get_flake().await.unwrap();
    assert_eq!(flake.generation, 1);
}

#[tokio::test]
async fn derive_object_cascade_overlapping_direct_pins_keep_both_targets() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob_a = upload_blob(&env, b"pin A blob").await;
    let manifest_a = manifest_with_blob("pin-a", &blob_a, 10);
    let path_a = put_manifest(&env, &manifest_a).await;
    let manifest_b = manifest_with_refs("pin-b", &[("a", &path_a)]);
    let path_b = put_manifest(&env, &manifest_b).await;

    env.store.pin_object(path_a.clone(), 0).await.unwrap();
    let flake = env.store.pin_object(path_b.clone(), 1).await.unwrap();
    assert_eq!(flake.generation, 2);
    assert!(flake.pinned_objects.contains_key(&path_a));
    assert!(flake.pinned_objects.contains_key(&path_b));

    // Derive A using B's manifest: A -> B, and ancestor B -> B'.
    let result = env
        .store
        .derive_object_cascade(&path_a, &manifest_b, 2, None)
        .await
        .unwrap();
    assert_eq!(result.old_path, path_a);
    assert_eq!(result.new_path, path_b);
    let b_prime = result.derived_objects[&path_b].clone();
    assert_ne!(b_prime, path_b);
    assert_eq!(result.flake.generation, 3);
    assert!(
        result.flake.pinned_objects.contains_key(&path_b),
        "B must remain pinned"
    );
    assert!(
        result.flake.pinned_objects.contains_key(&b_prime),
        "B' must also be pinned"
    );
    assert!(!result.flake.pinned_objects.contains_key(&path_a));
}

#[tokio::test]
async fn pin_tree_rejects_empty_tree_id_without_mutating_active_flake() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob = upload_blob(&env, b"pin tree validation blob").await;
    let snow = put_manifest(&env, &manifest_with_blob("pin-tree-val", &blob, 25)).await;
    let tree_key = env
        .store
        .put_tree(&make_tree(
            "pin-tree-validation",
            "main",
            &[("/snow", &snow)],
            TreeCompression::None,
        ))
        .await
        .unwrap()
        .tree_key;

    // Archive admission already initialized an explicit generation-0 flake.
    let flake_before = env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap();
    assert_eq!(SnowFlake::from_bytes(&flake_before).unwrap().generation, 0);

    // An empty tree_id must fail without mutating meta/snow.flake.
    let result = env.store.pin_tree("", 0, tree_key.clone()).await;
    assert!(matches!(
        result,
        Err(StorageError::Core(CoreError::Validation))
    ));
    assert_eq!(
        env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap(),
        flake_before
    );

    // With an existing active flake, meta/snow.flake stays byte-for-byte intact.
    env.store
        .pin_tree("main", 0, tree_key.clone())
        .await
        .unwrap();
    let flake_before = env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap();
    let result = env.store.pin_tree("", 1, tree_key).await;
    assert!(matches!(
        result,
        Err(StorageError::Core(CoreError::Validation))
    ));
    assert_eq!(
        env.memory.raw_bytes(ACTIVE_FLAKE_KEY).unwrap(),
        flake_before
    );
}

#[tokio::test]
async fn non_canonical_active_flake_fails_closed_for_get_gc_and_scrub() {
    let env = TestEnv::new(100, 20, ConditionalWriteMode::Auto);
    let blob = upload_blob(&env, b"active flake canonical blob").await;
    let snow = put_manifest(&env, &manifest_with_blob("active-canonical", &blob, 27)).await;
    env.store.pin_object(snow, 0).await.unwrap();

    // Create an orphan blob that GC would otherwise sweep.
    let orphan = upload_blob(&env, b"orphan should survive failed gc").await;
    let orphan_key = orphan.s3_key();

    let (flake, _) = env.store.get_flake().await.unwrap();
    let pretty = serde_json::to_vec_pretty(&flake).unwrap();
    assert_ne!(pretty, flake.canonical_bytes().unwrap());
    env.memory
        .corrupt_raw_bytes(ACTIVE_FLAKE_KEY, pretty)
        .unwrap();

    assert!(matches!(
        env.store.get_flake().await,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    env.clock.advance_secs(1_000);
    assert!(matches!(
        env.store
            .gc(GcOptions {
                grace_period_secs: Some(0),
                ..GcOptions::default()
            })
            .await,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    assert!(
        env.memory.contains(&orphan_key),
        "GC must fail closed before sweeping anything"
    );
    assert!(matches!(
        env.store.scrub().await,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    assert!(env.memory.contains(&orphan_key));
}
