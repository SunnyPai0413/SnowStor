use std::collections::BTreeSet;
use std::fs::{self, FileTimes, OpenOptions};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::Path;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{stream, StreamExt};
use snowstor_core::{
    BlobHash, HashAlgorithm, DEFAULT_ORPHAN_GRACE_SECS, DEFAULT_STAGING_GRACE_SECS,
};
use snowstor_storage::{
    run_blob_gc, run_blob_gc_at, BlobStore, ByteStream, GcOptions, IngestMethod, LocalFsBlobStore,
    LocalIngestOptions, MemBlobStore, StorageError,
};
use tempfile::TempDir;

fn setup() -> (TempDir, LocalFsBlobStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = LocalFsBlobStore::new(dir.path().join("data")).unwrap();
    (dir, store)
}

fn byte_stream(bytes: &[u8]) -> ByteStream {
    let owned = bytes.to_vec();
    let items: Vec<Result<Bytes, StorageError>> = vec![Ok(Bytes::from(owned))];
    Box::pin(stream::iter(items))
}

fn chunked_stream(chunks: &[&[u8]]) -> ByteStream {
    let items: Vec<Result<Bytes, StorageError>> = chunks
        .iter()
        .map(|chunk| Ok(Bytes::copy_from_slice(chunk)))
        .collect();
    Box::pin(stream::iter(items))
}

async fn collect_stream(mut stream: ByteStream) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        out.extend_from_slice(&chunk.unwrap());
    }
    out
}

async fn put_blob(store: &LocalFsBlobStore, content: &[u8]) -> BlobHash {
    let hash = BlobHash::sha256_from_bytes(content);
    store.put(&hash, byte_stream(content)).await.unwrap();
    hash
}

fn staging_is_empty(store: &LocalFsBlobStore) -> bool {
    fs::read_dir(store.staging_root()).unwrap().next().is_none()
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

fn set_mtime(path: &Path, time: SystemTime) {
    let original = fs::metadata(path).unwrap().permissions();
    let mut writable = original.clone();
    writable.set_mode(0o644);
    fs::set_permissions(path, writable).unwrap();
    let file = OpenOptions::new().write(true).open(path).unwrap();
    file.set_times(FileTimes::new().set_modified(time)).unwrap();
    drop(file);
    fs::set_permissions(path, original).unwrap();
}

fn rel(store: &LocalFsBlobStore, path: &Path) -> String {
    let relative = path.strip_prefix(store.data_root()).unwrap();
    relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

fn assert_sorted(values: &[String]) {
    assert!(
        values.windows(2).all(|window| window[0] <= window[1]),
        "report list is not sorted: {values:?}"
    );
}

#[tokio::test]
async fn blob_layout_put_get_exists_delete_and_permissions() {
    let (_dir, store) = setup();
    assert!(store.blobs_root().is_dir());
    assert!(store.staging_root().is_dir());

    let content = b"hello snowstor";
    let hash = BlobHash::sha256_from_bytes(content);
    let hex = hash.hex();
    let expected = store
        .data_root()
        .join("blobs")
        .join(&hex[0..2])
        .join(&hex[2..4])
        .join(format!("sha256-{hex}"));
    assert_eq!(store.resolve_path(&hash), expected);
    assert!(!store.exists(&hash).await.unwrap());

    store
        .put(&hash, chunked_stream(&[&b"hello "[..], &b"snowstor"[..]]))
        .await
        .unwrap();
    assert!(staging_is_empty(&store));
    assert!(expected.is_file());
    assert_eq!(mode(&expected), 0o444);
    assert!(store.exists(&hash).await.unwrap());

    let stream = store.get(&hash).await.unwrap();
    assert_eq!(collect_stream(stream).await, content);

    store.delete(&hash).await.unwrap();
    assert!(!store.exists(&hash).await.unwrap());
    assert!(!expected.exists());
    assert!(matches!(
        store.get(&hash).await,
        Err(StorageError::NotFound(_))
    ));
    // Deleting a missing blob is idempotent.
    store.delete(&hash).await.unwrap();
}

#[tokio::test]
async fn sha256_mismatch_and_stream_error_leave_no_partial_target() {
    let (_dir, store) = setup();
    let content = b"actual content";
    let wrong_hash = BlobHash::sha256_from_bytes(b"other content");
    let result = store.put(&wrong_hash, byte_stream(content)).await;
    assert!(matches!(
        result,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    assert!(!store.resolve_path(&wrong_hash).exists());
    assert!(staging_is_empty(&store));

    let good_hash = BlobHash::sha256_from_bytes(content);
    let items: Vec<Result<Bytes, StorageError>> = vec![
        Ok(Bytes::from_static(b"actual ")),
        Err(StorageError::InvalidState("stream boom".to_string())),
    ];
    let failing_stream: ByteStream = Box::pin(stream::iter(items));
    assert!(store.put(&good_hash, failing_stream).await.is_err());
    assert!(!store.resolve_path(&good_hash).exists());
    assert!(staging_is_empty(&store));

    // A non-file target path must fail without leaving staging residue.
    let target = store.resolve_path(&good_hash);
    fs::create_dir_all(&target).unwrap();
    let result = store.put(&good_hash, byte_stream(content)).await;
    assert!(matches!(result, Err(StorageError::InvalidState(_))));
    assert!(target.is_dir());
    assert!(staging_is_empty(&store));
}

#[tokio::test]
async fn blake3_verification_is_honestly_unsupported() {
    let (dir, store) = setup();
    let blake = BlobHash::parse(&format!("blake3-{}", "a".repeat(64))).unwrap();
    assert_eq!(blake.algorithm(), HashAlgorithm::Blake3);

    let err = store.put(&blake, byte_stream(b"x")).await.unwrap_err();
    assert!(matches!(err, StorageError::UnsupportedAlgorithm));
    assert!(!store.resolve_path(&blake).exists());
    assert!(staging_is_empty(&store));
    assert!(!store.exists(&blake).await.unwrap());
    assert!(matches!(
        store.get(&blake).await,
        Err(StorageError::NotFound(_))
    ));

    let source = dir.path().join("blake-source.bin");
    fs::write(&source, b"x").unwrap();
    assert!(matches!(
        store.ingest_reflink_or_copy(&blake, &source).await,
        Err(StorageError::UnsupportedAlgorithm)
    ));
    assert!(staging_is_empty(&store));

    let mem = MemBlobStore::new();
    assert!(matches!(
        mem.put(&blake, byte_stream(b"x")).await,
        Err(StorageError::UnsupportedAlgorithm)
    ));
    assert!(mem.is_empty());
}

#[tokio::test]
async fn duplicate_put_deduplicates_without_overwriting() {
    let (_dir, store) = setup();
    let content = b"duplicate content";
    let hash = BlobHash::sha256_from_bytes(content);
    store.put(&hash, byte_stream(content)).await.unwrap();

    let path = store.resolve_path(&hash);
    let first_meta = fs::metadata(&path).unwrap();
    let first_ino = first_meta.ino();
    let first_mtime = first_meta.modified().unwrap();

    store
        .put(
            &hash,
            chunked_stream(&[&b"duplicate "[..], &b"content"[..]]),
        )
        .await
        .unwrap();

    assert!(staging_is_empty(&store));
    let meta = fs::metadata(&path).unwrap();
    assert_eq!(meta.ino(), first_ino);
    assert_eq!(meta.modified().unwrap(), first_mtime);
    assert_eq!(mode(&path), 0o444);
    assert_eq!(
        collect_stream(store.get(&hash).await.unwrap()).await,
        content
    );
    assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
}

#[tokio::test]
async fn ingest_reflink_or_copy_probe_and_mismatch_cleanup() {
    let (dir, store) = setup();
    let source = dir.path().join("source.bin");
    let content = b"mirror source content";
    fs::write(&source, content).unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o640)).unwrap();

    let hash = BlobHash::sha256_from_bytes(content);
    let method = store.ingest_reflink_or_copy(&hash, &source).await.unwrap();
    assert!(matches!(method, IngestMethod::Reflink | IngestMethod::Copy));
    assert!(staging_is_empty(&store));

    let blob = store.resolve_path(&hash);
    assert!(blob.is_file());
    assert_eq!(mode(&blob), 0o444);
    assert_eq!(fs::read(&blob).unwrap(), content);
    assert_eq!(fs::read(&source).unwrap(), content);
    assert_eq!(mode(&source), 0o640);
    assert_ne!(
        fs::metadata(&source).unwrap().ino(),
        fs::metadata(&blob).unwrap().ino()
    );
    assert_eq!(
        collect_stream(store.get(&hash).await.unwrap()).await,
        content
    );

    let bad_hash = BlobHash::sha256_from_bytes(b"expected other bytes");
    let result = store.ingest_reflink_or_copy(&bad_hash, &source).await;
    assert!(matches!(
        result,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    assert!(!store.resolve_path(&bad_hash).exists());
    assert!(staging_is_empty(&store));
    assert_eq!(fs::read(&source).unwrap(), content);
    assert_eq!(mode(&source), 0o640);
}

#[tokio::test]
async fn dropzone_ingest_never_hardlinks_or_modifies_source() {
    for (label, options) in [
        ("dropzone_auto", LocalIngestOptions::dropzone_auto()),
        ("reflink_or_copy", LocalIngestOptions::reflink_or_copy()),
        (
            "streaming_copy",
            LocalIngestOptions {
                disable_reflink: true,
            },
        ),
    ] {
        let (dir, store) = setup();
        let source = dir.path().join(format!("{label}.bin"));
        let content = b"dropzone independent copy content";
        fs::write(&source, content).unwrap();
        fs::set_permissions(&source, fs::Permissions::from_mode(0o640)).unwrap();
        let before = fs::metadata(&source).unwrap();
        assert_eq!(mode(&source), 0o640);
        assert_eq!(before.nlink(), 1);

        let hash = BlobHash::sha256_from_bytes(content);
        let method = store
            .ingest_local_file(&hash, &source, options)
            .await
            .unwrap();
        assert!(
            matches!(method, IngestMethod::Reflink | IngestMethod::Copy),
            "{label}: unexpected ingest method {method:?}"
        );
        assert!(staging_is_empty(&store));

        let blob = store.resolve_path(&hash);
        assert_eq!(mode(&blob), 0o444);
        assert_eq!(fs::read(&blob).unwrap(), content);

        let after = fs::metadata(&source).unwrap();
        assert_eq!(mode(&source), 0o640, "{label}: source mode changed");
        assert_eq!(fs::read(&source).unwrap(), content);
        assert_eq!(after.ino(), before.ino(), "{label}: source inode changed");
        assert_eq!(after.nlink(), 1, "{label}: source gained a hardlink");
        assert_ne!(
            after.ino(),
            fs::metadata(&blob).unwrap().ino(),
            "{label}: blob must never share the source inode"
        );
    }
}

#[tokio::test]
async fn dropzone_ingest_preserves_0644_source_mode() {
    let (dir, store) = setup();
    let source = dir.path().join("dropzone-0644.bin");
    let content = b"world-readable dropzone source";
    fs::write(&source, content).unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o644)).unwrap();

    let hash = BlobHash::sha256_from_bytes(content);
    let method = store
        .ingest_local_file(&hash, &source, LocalIngestOptions::dropzone_auto())
        .await
        .unwrap();
    assert!(matches!(method, IngestMethod::Reflink | IngestMethod::Copy));
    assert_eq!(mode(&source), 0o644);
    assert_eq!(fs::read(&source).unwrap(), content);

    let blob = store.resolve_path(&hash);
    assert_eq!(mode(&blob), 0o444);
    assert_ne!(
        fs::metadata(&source).unwrap().ino(),
        fs::metadata(&blob).unwrap().ino()
    );
    assert!(staging_is_empty(&store));
}

#[tokio::test]
async fn dropzone_dedup_returns_deduplicated_and_leaves_source_untouched() {
    let (dir, store) = setup();
    let source = dir.path().join("dropzone-dedup.bin");
    let content = b"already stored dropzone content";
    fs::write(&source, content).unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o640)).unwrap();
    let before = fs::metadata(&source).unwrap();

    let existing = put_blob(&store, content).await;
    let existing_ino = fs::metadata(store.resolve_path(&existing)).unwrap().ino();

    let hash = BlobHash::sha256_from_bytes(content);
    let method = store
        .ingest_local_file(&hash, &source, LocalIngestOptions::dropzone_auto())
        .await
        .unwrap();
    assert_eq!(method, IngestMethod::Deduplicated);
    assert!(staging_is_empty(&store));

    let after = fs::metadata(&source).unwrap();
    assert_eq!(mode(&source), 0o640);
    assert_eq!(fs::read(&source).unwrap(), content);
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.nlink(), 1);
    assert_eq!(
        fs::metadata(store.resolve_path(&existing)).unwrap().ino(),
        existing_ino
    );
    assert_ne!(
        after.ino(),
        fs::metadata(store.resolve_path(&existing)).unwrap().ino()
    );
}

#[tokio::test]
async fn dropzone_hash_mismatch_preserves_source_and_cleans_staging() {
    let (dir, store) = setup();
    let source = dir.path().join("dropzone-bad-hash.bin");
    let content = b"actual dropzone bytes";
    fs::write(&source, content).unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o640)).unwrap();
    let before = fs::metadata(&source).unwrap();

    let bad_hash = BlobHash::sha256_from_bytes(b"expected other bytes");
    let result = store
        .ingest_local_file(&bad_hash, &source, LocalIngestOptions::dropzone_auto())
        .await;
    assert!(matches!(
        result,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    assert!(!store.resolve_path(&bad_hash).exists());
    assert!(staging_is_empty(&store));

    let after = fs::metadata(&source).unwrap();
    assert_eq!(mode(&source), 0o640);
    assert_eq!(fs::read(&source).unwrap(), content);
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.nlink(), 1);
}

#[tokio::test]
async fn dropzone_publish_failure_preserves_source_and_cleans_staging() {
    let (dir, store) = setup();
    let source = dir.path().join("dropzone-publish-fail.bin");
    let content = b"dropzone publish failure content";
    fs::write(&source, content).unwrap();
    fs::set_permissions(&source, fs::Permissions::from_mode(0o640)).unwrap();
    let before = fs::metadata(&source).unwrap();

    let hash = BlobHash::sha256_from_bytes(content);
    let blob = store.resolve_path(&hash);
    fs::create_dir_all(&blob).unwrap();

    let result = store
        .ingest_local_file(&hash, &source, LocalIngestOptions::dropzone_auto())
        .await;
    assert!(matches!(result, Err(StorageError::InvalidState(_))));
    assert!(blob.is_dir());
    assert!(staging_is_empty(&store));

    let after = fs::metadata(&source).unwrap();
    assert_eq!(mode(&source), 0o640);
    assert_eq!(fs::read(&source).unwrap(), content);
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.nlink(), 1);
}

#[tokio::test]
async fn dropzone_auto_options_match_reflink_or_copy() {
    assert_eq!(
        LocalIngestOptions::dropzone_auto(),
        LocalIngestOptions::reflink_or_copy()
    );
    assert!(!LocalIngestOptions::dropzone_auto().disable_reflink);
}

#[tokio::test]
async fn mirror_safe_ingest_keeps_source_mode_mtime_and_inode() {
    let (dir, store) = setup();
    let source = dir.path().join("mirror-source.bin");
    let content = b"mirror incremental source";
    fs::write(&source, content).unwrap();
    let old_time = SystemTime::now() - Duration::from_secs(120);
    {
        let file = OpenOptions::new().write(true).open(&source).unwrap();
        file.set_times(FileTimes::new().set_modified(old_time))
            .unwrap();
    }
    fs::set_permissions(&source, fs::Permissions::from_mode(0o640)).unwrap();

    let before = fs::metadata(&source).unwrap();
    assert_eq!(mode(&source), 0o640);
    let before_mtime = before.modified().unwrap();

    let hash = BlobHash::sha256_from_bytes(content);
    let method = store
        .ingest_local_file(&hash, &source, LocalIngestOptions::reflink_or_copy())
        .await
        .unwrap();
    assert!(matches!(method, IngestMethod::Reflink | IngestMethod::Copy));

    let after = fs::metadata(&source).unwrap();
    assert_eq!(mode(&source), 0o640);
    assert_eq!(after.modified().unwrap(), before_mtime);
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.nlink(), 1);
    assert_eq!(fs::read(&source).unwrap(), content);

    let blob = store.resolve_path(&hash);
    assert_eq!(mode(&blob), 0o444);
    assert_eq!(fs::read(&blob).unwrap(), content);
    assert_ne!(
        fs::metadata(&blob).unwrap().ino(),
        before.ino(),
        "mirror-safe ingest must never hardlink the source inode"
    );
    assert!(staging_is_empty(&store));
}

#[tokio::test]
async fn export_overwrites_existing_readonly_destination() {
    let (dir, store) = setup();
    let content = b"blob exported over read-only target";
    let hash = put_blob(&store, content).await;
    let blob = store.resolve_path(&hash);
    let blob_ino = fs::metadata(&blob).unwrap().ino();

    let dest = dir.path().join("readonly-dest.bin");
    fs::write(&dest, b"stale read-only destination bytes").unwrap();
    fs::set_permissions(&dest, fs::Permissions::from_mode(0o444)).unwrap();
    assert_eq!(mode(&dest), 0o444);

    store.export_to_path(&hash, &dest).await.unwrap();
    assert_eq!(fs::read(&dest).unwrap(), content);
    assert_eq!(fs::read(&blob).unwrap(), content);
    assert_eq!(mode(&blob), 0o444);
    assert_eq!(fs::metadata(&blob).unwrap().ino(), blob_ino);
}

#[tokio::test]
async fn export_refuses_to_overwrite_source_blob_itself() {
    let (dir, store) = setup();
    let content = b"source blob must survive export onto itself";
    let hash = put_blob(&store, content).await;
    let blob = store.resolve_path(&hash);
    let blob_ino = fs::metadata(&blob).unwrap().ino();

    // Directly targeting the blob path.
    let err = store.export_to_path(&hash, &blob).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(blob.is_file());
    assert_eq!(fs::read(&blob).unwrap(), content);
    assert_eq!(mode(&blob), 0o444);
    assert_eq!(fs::metadata(&blob).unwrap().ino(), blob_ino);

    // Through a symlinked parent directory pointing at the blob's directory.
    let parent_link = dir.path().join("blob-parent-link");
    std::os::unix::fs::symlink(blob.parent().unwrap(), &parent_link).unwrap();
    let via_parent_link = parent_link.join(blob.file_name().unwrap());
    let err = store
        .export_to_path(&hash, &via_parent_link)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(blob.is_file());
    assert_eq!(fs::read(&blob).unwrap(), content);
    assert_eq!(mode(&blob), 0o444);
    assert_eq!(fs::metadata(&blob).unwrap().ino(), blob_ino);

    // Through a symlink directly to the blob inode.
    let direct_link = dir.path().join("blob-link");
    std::os::unix::fs::symlink(&blob, &direct_link).unwrap();
    let err = store.export_to_path(&hash, &direct_link).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(blob.is_file());
    assert_eq!(fs::read(&blob).unwrap(), content);
    assert_eq!(mode(&blob), 0o444);
    assert_eq!(fs::metadata(&blob).unwrap().ino(), blob_ino);
    assert!(fs::symlink_metadata(&direct_link)
        .unwrap()
        .file_type()
        .is_symlink());

    // Through a hardlink to the blob inode.
    let hard_link = dir.path().join("blob-hardlink");
    fs::hard_link(&blob, &hard_link).unwrap();
    let err = store.export_to_path(&hash, &hard_link).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(blob.is_file());
    assert_eq!(fs::read(&blob).unwrap(), content);
    assert_eq!(mode(&blob), 0o444);
    assert_eq!(fs::metadata(&blob).unwrap().ino(), blob_ino);
    assert_eq!(fs::read(&hard_link).unwrap(), content);
    fs::remove_file(&hard_link).unwrap();
}

#[tokio::test]
async fn export_refuses_to_overwrite_any_other_stored_blob() {
    let (dir, store) = setup();
    let content_a = b"blob A exported bytes";
    let content_b = b"blob B must survive untouched";
    let hash_a = put_blob(&store, content_a).await;
    let hash_b = put_blob(&store, content_b).await;
    let blob_a = store.resolve_path(&hash_a);
    let blob_b = store.resolve_path(&hash_b);
    let blob_b_ino = fs::metadata(&blob_b).unwrap().ino();
    let blob_b_dir_entries = fs::read_dir(blob_b.parent().unwrap()).unwrap().count();

    // Directly targeting another hash's blob path.
    let err = store.export_to_path(&hash_a, &blob_b).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(blob_a.is_file());
    assert_eq!(fs::read(&blob_a).unwrap(), content_a);
    assert!(blob_b.is_file());
    assert_eq!(fs::read(&blob_b).unwrap(), content_b);
    assert_eq!(mode(&blob_b), 0o444);
    assert_eq!(fs::metadata(&blob_b).unwrap().ino(), blob_b_ino);

    // Through a symlinked parent directory resolving into blob B's directory,
    // both for the existing blob path and for a not-yet-existing entry inside
    // `blobs/`.
    let parent_link = dir.path().join("blob-b-parent-link");
    std::os::unix::fs::symlink(blob_b.parent().unwrap(), &parent_link).unwrap();
    let via_parent_link = parent_link.join(blob_b.file_name().unwrap());
    let err = store
        .export_to_path(&hash_a, &via_parent_link)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(blob_a.is_file());
    assert_eq!(fs::read(&blob_a).unwrap(), content_a);
    assert!(blob_b.is_file());
    assert_eq!(fs::read(&blob_b).unwrap(), content_b);
    assert_eq!(mode(&blob_b), 0o444);
    assert_eq!(fs::metadata(&blob_b).unwrap().ino(), blob_b_ino);

    let via_nonexistent_entry = parent_link.join("sha256-nonexistent-new-blob");
    let err = store
        .export_to_path(&hash_a, &via_nonexistent_entry)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(!via_nonexistent_entry.exists());
    assert_eq!(
        fs::read_dir(blob_b.parent().unwrap()).unwrap().count(),
        blob_b_dir_entries
    );
    assert_eq!(fs::read(&blob_b).unwrap(), content_b);
    assert_eq!(mode(&blob_b), 0o444);
    assert_eq!(fs::metadata(&blob_b).unwrap().ino(), blob_b_ino);

    // A hardlink to another stored blob's inode outside `blobs/` is explicitly
    // out of scope for the O(1) export safety contract: detecting it would
    // require an O(N) scan of `blobs/` or an in-memory inode index, so it is
    // not asserted here. A hardlink to the *source* blob inode is still
    // rejected by the O(1) `(dev, ino)` check (tested in
    // `export_refuses_to_overwrite_source_blob_itself`).
}

#[tokio::test]
async fn export_refuses_symlink_inside_blobs_pointing_outside() {
    let (dir, store) = setup();
    let content_a = b"blob A exported bytes";
    let content_b = b"blob B must survive untouched";
    let hash_a = put_blob(&store, content_a).await;
    let hash_b = put_blob(&store, content_b).await;
    let blob_a = store.resolve_path(&hash_a);
    let blob_b = store.resolve_path(&hash_b);
    let blob_b_ino = fs::metadata(&blob_b).unwrap().ino();
    let blob_b_dir = blob_b.parent().unwrap().to_path_buf();

    // A symlink located inside `blobs/` that points to an existing ordinary
    // external file must be rejected without unlinking the symlink.
    let external = dir.path().join("external-target.bin");
    fs::write(&external, b"external bytes").unwrap();
    let live_link = blob_b_dir.join("escape-live-link");
    std::os::unix::fs::symlink(&external, &live_link).unwrap();
    let err = store.export_to_path(&hash_a, &live_link).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(fs::symlink_metadata(&live_link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(fs::read_link(&live_link).unwrap(), external);
    assert_eq!(fs::read(&external).unwrap(), b"external bytes");

    // A dangling symlink located inside `blobs/` pointing to a missing
    // external path must likewise be rejected without creating the target.
    let missing_external = dir.path().join("missing-external.bin");
    let dangling_link = blob_b_dir.join("escape-dangling-link");
    std::os::unix::fs::symlink(&missing_external, &dangling_link).unwrap();
    let err = store
        .export_to_path(&hash_a, &dangling_link)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(fs::symlink_metadata(&dangling_link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(fs::read_link(&dangling_link).unwrap(), missing_external);
    assert!(!missing_external.exists());

    assert_eq!(fs::read(&blob_a).unwrap(), content_a);
    assert!(blob_b.is_file());
    assert_eq!(fs::read(&blob_b).unwrap(), content_b);
    assert_eq!(mode(&blob_b), 0o444);
    assert_eq!(fs::metadata(&blob_b).unwrap().ino(), blob_b_ino);
}

#[tokio::test]
async fn export_refuses_dangling_intermediate_symlink_into_blobs() {
    let (dir, store) = setup();
    let content_a = b"blob A exported bytes";
    let content_b = b"blob B must survive untouched";
    let hash_a = put_blob(&store, content_a).await;
    let hash_b = put_blob(&store, content_b).await;
    let blob_b = store.resolve_path(&hash_b);
    let blob_b_ino = fs::metadata(&blob_b).unwrap().ino();

    // `alias` is a dangling directory symlink pointing into `blobs/`; the
    // destination `alias/file` must resolve through it and be rejected, not
    // treated as an ordinary path under the external ancestor.
    let missing_blob_dir = store.blobs_root().join("missing-dir");
    let alias = dir.path().join("dangling-alias");
    std::os::unix::fs::symlink(&missing_blob_dir, &alias).unwrap();
    let dest = alias.join("file.bin");

    let err = store.export_to_path(&hash_a, &dest).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(!missing_blob_dir.exists());
    assert!(!dest.exists());
    assert!(fs::symlink_metadata(&alias)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(fs::read_link(&alias).unwrap(), missing_blob_dir);

    assert_eq!(fs::read(&blob_b).unwrap(), content_b);
    assert_eq!(mode(&blob_b), 0o444);
    assert_eq!(fs::metadata(&blob_b).unwrap().ino(), blob_b_ino);
}

#[tokio::test]
async fn export_refuses_alias_into_blobs_with_missing_component_and_dotdot_escape() {
    let (dir, store) = setup();
    let content_a = b"blob A exported bytes";
    let content_b = b"blob B must survive untouched";
    let hash_a = put_blob(&store, content_a).await;
    let hash_b = put_blob(&store, content_b).await;
    let blob_b = store.resolve_path(&hash_b);
    let blob_b_ino = fs::metadata(&blob_b).unwrap().ino();

    // A symlink pointing at `blobs/` followed by a missing component and `..`
    // must be rejected before `create_dir_all` can create anything inside
    // `blobs/` (lexical `..` must not hide the traversal through `blobs/`).
    let alias = dir.path().join("blobs-root-alias");
    std::os::unix::fs::symlink(store.blobs_root(), &alias).unwrap();
    let missing_in_blobs = store.blobs_root().join("missing");
    let dest = alias
        .join("missing")
        .join("..")
        .join("..")
        .join("escape.bin");

    let err = store.export_to_path(&hash_a, &dest).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(
        !missing_in_blobs.exists(),
        "export must not create directories inside blobs/"
    );
    assert!(!store.data_root().join("escape.bin").exists());
    assert!(fs::symlink_metadata(&alias)
        .unwrap()
        .file_type()
        .is_symlink());

    // The same combination through a dangling symlink target inside `blobs/`
    // must not create the missing directory inside `blobs/` either.
    let dangling_alias = dir.path().join("blobs-dangling-alias");
    let missing_blob_dir = store.blobs_root().join("missing-dir");
    std::os::unix::fs::symlink(&missing_blob_dir, &dangling_alias).unwrap();
    let dest2 = dangling_alias
        .join("missing")
        .join("..")
        .join("..")
        .join("escape2.bin");

    let err = store.export_to_path(&hash_a, &dest2).await.unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(!missing_blob_dir.exists());
    assert!(!store.data_root().join("escape2.bin").exists());
    assert!(fs::symlink_metadata(&dangling_alias)
        .unwrap()
        .file_type()
        .is_symlink());

    assert!(blob_b.is_file());
    assert_eq!(fs::read(&blob_b).unwrap(), content_b);
    assert_eq!(mode(&blob_b), 0o444);
    assert_eq!(fs::metadata(&blob_b).unwrap().ino(), blob_b_ino);
}

#[tokio::test]
async fn export_replaces_external_live_symlink_without_following_target() {
    let (dir, store) = setup();
    let content_a = b"blob A exported over external symlink";
    let hash_a = put_blob(&store, content_a).await;
    let blob_a = store.resolve_path(&hash_a);

    let external = dir.path().join("external-target.bin");
    fs::write(&external, b"external target must stay untouched").unwrap();
    let dest_link = dir.path().join("external-link.bin");
    std::os::unix::fs::symlink(&external, &dest_link).unwrap();

    store.export_to_path(&hash_a, &dest_link).await.unwrap();

    assert!(fs::symlink_metadata(&dest_link)
        .unwrap()
        .file_type()
        .is_file());
    assert_eq!(fs::read(&dest_link).unwrap(), content_a);
    assert_eq!(
        fs::read(&external).unwrap(),
        b"external target must stay untouched"
    );
    assert_eq!(fs::read(&blob_a).unwrap(), content_a);
    assert_eq!(mode(&blob_a), 0o444);
}

#[tokio::test]
async fn export_refuses_dangling_symlink_with_parent_dir_or_blobs_target() {
    let (dir, store) = setup();
    let content_a = b"blob A exported bytes";
    let hash_a = put_blob(&store, content_a).await;
    let blob_a = store.resolve_path(&hash_a);

    // Dangling symlink whose link target contains `..`.
    let missing = dir.path().join("missing-target.bin");
    let dotdot_link = dir.path().join("dotdot-dangling-link.bin");
    let dotdot_target = "missing-dir/../missing-target.bin";
    std::os::unix::fs::symlink(dotdot_target, &dotdot_link).unwrap();
    let err = store
        .export_to_path(&hash_a, &dotdot_link)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(fs::symlink_metadata(&dotdot_link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(
        fs::read_link(&dotdot_link).unwrap(),
        Path::new(dotdot_target)
    );
    assert!(!missing.exists());

    // Dangling symlink pointing inside `blobs/` (without `..`).
    let blobs_target = store.blobs_root().join("missing-dir").join("escape.bin");
    let blobs_link = dir.path().join("blobs-dangling-link.bin");
    std::os::unix::fs::symlink(&blobs_target, &blobs_link).unwrap();
    let err = store
        .export_to_path(&hash_a, &blobs_link)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidState(_)));
    assert!(fs::symlink_metadata(&blobs_link)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(fs::read_link(&blobs_link).unwrap(), blobs_target);
    assert!(!blobs_target.exists());

    assert_eq!(fs::read(&blob_a).unwrap(), content_a);
    assert_eq!(mode(&blob_a), 0o444);
}

#[tokio::test]
async fn export_reflink_or_copy_matches_blob_content() {
    let (dir, store) = setup();
    let content = b"export me intact";
    let hash = put_blob(&store, content).await;
    let blob = store.resolve_path(&hash);

    let dest = dir.path().join("export").join("nested").join("out.bin");
    store.export_to_path(&hash, &dest).await.unwrap();
    assert_eq!(fs::read(&dest).unwrap(), content);
    assert_eq!(fs::read(&blob).unwrap(), content);
    assert_eq!(mode(&blob), 0o444);

    let dest2 = dir.path().join("out2.bin");
    store.export_to_path(&hash, &dest2).await.unwrap();
    assert_eq!(fs::read(&dest2).unwrap(), content);

    let missing = BlobHash::sha256_from_bytes(b"missing blob");
    assert!(matches!(
        store
            .export_to_path(&missing, dir.path().join("missing.bin"))
            .await,
        Err(StorageError::NotFound(_))
    ));
}

#[tokio::test]
async fn syncfs_succeeds_after_put() {
    let (_dir, store) = setup();
    let hash = put_blob(&store, b"sync me").await;
    assert!(store.exists(&hash).await.unwrap());
    store.sync_filesystem().unwrap();
    store.syncfs().unwrap();
}

#[tokio::test]
async fn mem_blob_store_primitives_and_validation() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<MemBlobStore>();
    assert_send_sync::<LocalFsBlobStore>();

    let mem = MemBlobStore::new();
    assert!(mem.is_empty());
    assert_eq!(mem.len(), 0);

    let content = b"memory blob content";
    let hash = BlobHash::sha256_from_bytes(content);
    assert!(!mem.exists(&hash).await.unwrap());
    assert!(matches!(
        mem.get(&hash).await,
        Err(StorageError::NotFound(_))
    ));

    mem.put(
        &hash,
        chunked_stream(&[&b"memory "[..], &b"blob content"[..]]),
    )
    .await
    .unwrap();
    assert!(mem.exists(&hash).await.unwrap());
    assert!(mem.contains(&hash));
    assert_eq!(mem.len(), 1);
    assert_eq!(mem.raw_bytes(&hash).unwrap().as_ref(), content);
    assert_eq!(mem.keys(), vec![hash.clone()]);

    let clone = mem.clone();
    assert_eq!(
        collect_stream(clone.get(&hash).await.unwrap()).await,
        content
    );

    mem.put(&hash, byte_stream(content)).await.unwrap();
    assert_eq!(mem.len(), 1);

    let other = BlobHash::sha256_from_bytes(b"other memory blob");
    assert!(matches!(
        mem.put(&other, byte_stream(content)).await,
        Err(StorageError::IntegrityMismatch { .. })
    ));
    assert!(!mem.exists(&other).await.unwrap());

    mem.delete(&hash).await.unwrap();
    assert!(!mem.exists(&hash).await.unwrap());
    mem.delete(&hash).await.unwrap();
    assert!(mem.is_empty());

    mem.put(&other, byte_stream(b"other memory blob"))
        .await
        .unwrap();
    mem.clear();
    assert!(mem.is_empty());
}

#[tokio::test]
async fn gc_keeps_active_protects_young_and_deletes_old_orphans_and_staging() {
    let (_dir, store) = setup();
    let active_hash = put_blob(&store, b"active blob").await;
    let young_hash = put_blob(&store, b"young orphan blob").await;
    let old_hash = put_blob(&store, b"old orphan blob").await;

    let active_path = store.resolve_path(&active_hash);
    let young_path = store.resolve_path(&young_hash);
    let old_path = store.resolve_path(&old_hash);

    let now = SystemTime::now();
    let grace_secs = 3600;
    let old_time = now - Duration::from_secs(grace_secs * 2);
    let young_time = now - Duration::from_secs(10);
    set_mtime(&active_path, old_time);
    set_mtime(&young_path, young_time);
    set_mtime(&old_path, old_time);

    let staging_young = store.staging_root().join("staging-young.tmp");
    let staging_old = store.staging_root().join("staging-old.tmp");
    fs::write(&staging_young, b"young staging").unwrap();
    fs::write(&staging_old, b"old staging").unwrap();
    set_mtime(&staging_young, young_time);
    set_mtime(&staging_old, old_time);

    let unexpected_root_file = store.blobs_root().join("README.txt");
    fs::write(&unexpected_root_file, b"keep me").unwrap();
    let bad_shard_dir = store.blobs_root().join("zz");
    let bad_shard_file = bad_shard_dir
        .join("zz")
        .join(format!("sha256-{}", "a".repeat(64)));
    fs::create_dir_all(bad_shard_file.parent().unwrap()).unwrap();
    fs::write(&bad_shard_file, b"wrong shard").unwrap();
    set_mtime(&bad_shard_file, old_time);
    let wrong_name_file = store.blobs_root().join("aa").join("bb").join("not-a-blob");
    fs::create_dir_all(wrong_name_file.parent().unwrap()).unwrap();
    fs::write(&wrong_name_file, b"not a blob").unwrap();
    set_mtime(&wrong_name_file, old_time);

    let now_dt: DateTime<Utc> = now.into();
    let active_set: BTreeSet<BlobHash> = [active_hash.clone()].into_iter().collect();
    let report = run_blob_gc(
        &store,
        &active_set,
        GcOptions::new(grace_secs)
            .with_staging_grace_secs(grace_secs)
            .with_now(now_dt),
    )
    .unwrap();

    assert!(!report.dry_run);
    assert_eq!(report.file_grace_secs, grace_secs);
    assert_eq!(report.staging_grace_secs, grace_secs);
    assert_eq!(report.active_blobs, 1);
    assert!(report.would_delete.is_empty());

    let active_rel = rel(&store, &active_path);
    let young_rel = rel(&store, &young_path);
    let old_rel = rel(&store, &old_path);
    let staging_young_rel = rel(&store, &staging_young);
    let staging_old_rel = rel(&store, &staging_old);

    assert!(report.skipped.contains(&active_rel));
    assert!(report.skipped.contains(&rel(&store, &unexpected_root_file)));
    assert!(report.skipped.contains(&rel(&store, &bad_shard_dir)));
    assert!(report.skipped.contains(&rel(&store, &wrong_name_file)));
    assert!(report.protected.contains(&young_rel));
    assert!(report.protected.contains(&staging_young_rel));
    assert!(report.deleted.contains(&old_rel));
    assert!(report.deleted.contains(&staging_old_rel));

    assert!(active_path.is_file());
    assert!(young_path.is_file());
    assert!(!old_path.exists());
    assert!(staging_young.is_file());
    assert!(!staging_old.exists());
    assert!(unexpected_root_file.is_file());
    assert!(bad_shard_file.is_file());
    assert!(wrong_name_file.is_file());

    assert_sorted(&report.deleted);
    assert_sorted(&report.would_delete);
    assert_sorted(&report.protected);
    assert_sorted(&report.skipped);
}

#[tokio::test]
async fn gc_dry_run_deletes_nothing_and_report_is_deterministic() {
    let (_dir, store) = setup();
    let mut paths = Vec::new();
    for i in 0..4 {
        let content = format!("gc deterministic orphan {i}");
        let hash = put_blob(&store, content.as_bytes()).await;
        paths.push(store.resolve_path(&hash));
    }

    let now = SystemTime::now();
    let old_time = now - Duration::from_secs(10_000);
    for path in &paths {
        set_mtime(path, old_time);
    }
    let staging_old = store.staging_root().join("staging-z-old.tmp");
    fs::write(&staging_old, b"old staging").unwrap();
    set_mtime(&staging_old, old_time);

    let now_dt: DateTime<Utc> = now.into();
    let dry_options = GcOptions::new(60)
        .with_staging_grace_secs(60)
        .with_dry_run(true)
        .with_now(now_dt);

    let report1 =
        run_blob_gc_at(store.data_root(), Vec::<String>::new(), dry_options.clone()).unwrap();
    assert!(report1.dry_run);
    assert!(report1.deleted.is_empty());
    assert_eq!(report1.would_delete.len(), 5);
    for path in &paths {
        assert!(path.is_file());
        assert!(report1.would_delete.contains(&rel(&store, path)));
    }
    assert!(staging_old.is_file());
    assert!(report1.would_delete.contains(&rel(&store, &staging_old)));
    assert_sorted(&report1.deleted);
    assert_sorted(&report1.would_delete);
    assert_sorted(&report1.protected);
    assert_sorted(&report1.skipped);

    let report2 = store.run_gc(Vec::<String>::new(), dry_options).unwrap();
    assert_eq!(report1, report2);
    for path in &paths {
        assert!(path.is_file());
    }
    assert!(staging_old.is_file());

    let real = run_blob_gc(
        &store,
        Vec::<String>::new(),
        GcOptions::new(60)
            .with_staging_grace_secs(60)
            .with_now(now_dt),
    )
    .unwrap();
    assert!(!real.dry_run);
    assert!(real.would_delete.is_empty());
    assert_eq!(real.deleted, report1.would_delete);
    for path in &paths {
        assert!(!path.exists());
    }
    assert!(!staging_old.exists());
    assert_sorted(&real.deleted);
}

#[test]
fn gc_options_defaults_use_seven_day_graces() {
    let options = GcOptions::default();
    assert_eq!(options.file_grace_secs, DEFAULT_ORPHAN_GRACE_SECS);
    assert_eq!(options.staging_grace_secs, DEFAULT_STAGING_GRACE_SECS);
    assert_eq!(options.file_grace_secs, 7 * 24 * 60 * 60);
    assert_eq!(options.staging_grace_secs, 7 * 24 * 60 * 60);
    assert!(!options.dry_run);
    assert!(options.now_override.is_none());

    let custom = GcOptions::new(42);
    assert_eq!(custom.file_grace_secs, 42);
    assert_eq!(custom.staging_grace_secs, DEFAULT_STAGING_GRACE_SECS);

    let custom = custom.with_staging_grace_secs(9);
    assert_eq!(custom.staging_grace_secs, 9);
    assert_eq!(custom.with_grace_secs(7).file_grace_secs, 7);
}

#[tokio::test]
async fn gc_uses_independent_blob_and_staging_grace_periods() {
    let (_dir, store) = setup();
    let now = SystemTime::now();
    let old = now - Duration::from_secs(200);

    // Case 1: blob grace long (protected), staging grace short (deleted).
    let blob_hash = put_blob(&store, b"orphan blob with long grace").await;
    let blob_path = store.resolve_path(&blob_hash);
    set_mtime(&blob_path, old);
    let staging = store.staging_root().join("staging-short-grace.tmp");
    fs::write(&staging, b"staging short grace").unwrap();
    set_mtime(&staging, old);

    let options = GcOptions::default()
        .with_grace_secs(1000)
        .with_staging_grace_secs(60)
        .with_now(now.into());
    assert_eq!(options.file_grace_secs, 1000);
    assert_eq!(options.staging_grace_secs, 60);

    let report = run_blob_gc(&store, Vec::<String>::new(), options).unwrap();
    assert_eq!(report.file_grace_secs, 1000);
    assert_eq!(report.staging_grace_secs, 60);
    assert!(report.protected.contains(&rel(&store, &blob_path)));
    assert!(report.deleted.contains(&rel(&store, &staging)));
    assert!(blob_path.is_file());
    assert!(!staging.exists());

    // Case 2: blob grace short (deleted), staging grace long (protected).
    let blob_hash2 = put_blob(&store, b"orphan blob with short grace").await;
    let blob_path2 = store.resolve_path(&blob_hash2);
    set_mtime(&blob_path2, old);
    let staging2 = store.staging_root().join("staging-long-grace.tmp");
    fs::write(&staging2, b"staging long grace").unwrap();
    set_mtime(&staging2, old);

    let options = GcOptions::default()
        .with_grace_secs(60)
        .with_staging_grace_secs(1000)
        .with_now(now.into());
    let report = run_blob_gc(&store, Vec::<String>::new(), options).unwrap();
    assert_eq!(report.file_grace_secs, 60);
    assert_eq!(report.staging_grace_secs, 1000);
    assert!(report.deleted.contains(&rel(&store, &blob_path2)));
    assert!(report.protected.contains(&rel(&store, &staging2)));
    assert!(!blob_path2.exists());
    assert!(staging2.is_file());
}
