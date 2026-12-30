mod common;

use std::collections::HashSet;
use std::fs;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use snowstor::{
    apply_gc, ensure_same_fs, ingest_source, plan_gc, run_blob_gc, run_gc_with_db,
    validate_tree_name, validate_virtual_path, BlobHash, BlobStore, EntityKind, GcOptions,
    IngestBatchItem, IngestMethod, LocalIngestOptions, OpenMode, Store,
};

fn fresh_store() -> (tempfile::TempDir, BlobStore) {
    let tmp = tempfile::tempdir().unwrap();
    let store = BlobStore::new(tmp.path().join("data")).unwrap();
    (tmp, store)
}

#[test]
fn blob_store_layout_dedup_staging_atomicity_and_target_guards() {
    let (_tmp, store) = fresh_store();
    assert!(store.blobs_root().is_dir());
    assert!(store.staging_root().is_dir());

    let content = b"hello snowstor";
    let hash = hash_of(content);
    let hex = hash.hex();
    let expected = store
        .data_root()
        .join("blobs")
        .join(&hex[0..2])
        .join(&hex[2..4])
        .join(format!("sha256-{hex}"));
    assert_eq!(store.blob_path(&hash), expected);

    let outcome = store.put_reader(&hash, &content[..]).unwrap();
    assert_eq!(outcome.method, IngestMethod::Copy);
    assert_eq!(outcome.size, content.len() as u64);
    assert!(staging_empty(&store));
    assert!(expected.is_file());
    assert_eq!(mode(&expected), 0o444);
    assert_eq!(fs::read(&expected).unwrap(), content);
    assert!(store.blob_exists(&hash).unwrap());
    assert_eq!(
        store.verify_blob_sha256(&hash).unwrap(),
        content.len() as u64
    );
    assert!(!store.blob_exists(&hash_of(b"missing")).unwrap());
    store.syncfs().unwrap();

    let first = fs::metadata(&expected).unwrap();
    let first_ino = first.ino();
    let first_mtime = first.modified().unwrap();
    let again = store.put_reader(&hash, &content[..]).unwrap();
    assert_eq!(again.method, IngestMethod::Deduplicated);
    assert_eq!(again.size, content.len() as u64);
    assert!(staging_empty(&store));
    let second = fs::metadata(&expected).unwrap();
    assert_eq!(
        second.ino(),
        first_ino,
        "duplicate put must not replace blob"
    );
    assert_eq!(second.modified().unwrap(), first_mtime);

    // Hash mismatch must fail without publishing a partial blob.
    let wrong = hash_of(b"other bytes");
    assert_err_contains(store.put_reader(&wrong, &content[..]), "integrity mismatch");
    assert!(!store.blob_path(&wrong).exists());
    assert!(staging_empty(&store));
    assert_eq!(fs::read(&expected).unwrap(), content);

    // A non-regular target must be rejected instead of replaced.
    let dir_content = b"target is a directory";
    let dir_hash = hash_of(dir_content);
    let dir_target = store.blob_path(&dir_hash);
    fs::create_dir_all(&dir_target).unwrap();
    assert_err_contains(
        store.put_reader(&dir_hash, &dir_content[..]),
        "not a regular file",
    );
    assert!(dir_target.is_dir());
    assert!(staging_empty(&store));

    // Blake3 verification is honestly unsupported (no fake pass).
    let blake = BlobHash::parse(&format!("blake3-{}", "a".repeat(64))).unwrap();
    assert_err_contains(
        store.put_reader(&blake, &b"x"[..]),
        "unsupported hash algorithm",
    );
    assert!(!store.blob_path(&blake).exists());
    assert!(staging_empty(&store));

    let src = store.data_root().parent().unwrap().join("blake-source");
    write_file(&src, b"x");
    assert_err_contains(
        store.ingest_local_file(&src, &blake, LocalIngestOptions::default()),
        "unsupported hash algorithm",
    );
    assert!(staging_empty(&store));
}

#[test]
fn ingest_local_file_reflink_or_copy_never_modifies_or_hardlinks_source() {
    for (label, options, expect_copy) in [
        (
            "copy",
            LocalIngestOptions {
                allow_reflink: false,
                verify_existing_hash: false,
            },
            true,
        ),
        ("auto", LocalIngestOptions::default(), false),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let store = BlobStore::new(tmp.path().join("data")).unwrap();
        let source = tmp.path().join(format!("{label}.bin"));
        let content = format!("source content for {label}");
        write_file(&source, content.as_bytes());
        fs::set_permissions(&source, fs::Permissions::from_mode(0o640)).unwrap();
        let stamp = old_time(120);
        set_mtime(&source, stamp);
        let before = fs::metadata(&source).unwrap();
        let hash = hash_of(content.as_bytes());

        let outcome = store.ingest_local_file(&source, &hash, options).unwrap();
        if expect_copy {
            assert_eq!(outcome.method, IngestMethod::Copy, "{label}: forced copy");
        } else {
            assert!(
                matches!(outcome.method, IngestMethod::Reflink | IngestMethod::Copy),
                "{label}: unexpected method {:?}",
                outcome.method
            );
        }
        assert_eq!(outcome.size, content.len() as u64);
        let blob = store.blob_path(&hash);
        assert_eq!(mode(&blob), 0o444);
        assert_eq!(fs::read(&blob).unwrap(), content.as_bytes());
        assert!(staging_empty(&store));

        let after = fs::metadata(&source).unwrap();
        assert_eq!(mode(&source), 0o640, "{label}: source mode polluted");
        assert_eq!(fs::read(&source).unwrap(), content.as_bytes());
        assert_eq!(after.ino(), before.ino(), "{label}: source inode changed");
        assert_eq!(after.nlink(), 1, "{label}: source gained a hardlink");
        assert_eq!(
            after.modified().unwrap(),
            stamp,
            "{label}: source mtime changed"
        );
        assert_ne!(after.ino(), fs::metadata(&blob).unwrap().ino());
        assert_eq!(after.dev(), fs::metadata(&blob).unwrap().dev());

        // Re-ingesting identical content deduplicates without touching source or blob.
        let blob_ino = fs::metadata(&blob).unwrap().ino();
        let again = store.ingest_local_file(&source, &hash, options).unwrap();
        assert_eq!(again.method, IngestMethod::Deduplicated, "{label}: dedup");
        assert_eq!(fs::metadata(&blob).unwrap().ino(), blob_ino);
        assert_eq!(mode(&source), 0o640);
        assert_eq!(fs::metadata(&source).unwrap().nlink(), 1);

        // Wrong hash cleans staging and leaves the source untouched.
        let wrong = hash_of(b"not the source content");
        assert_err_contains(
            store.ingest_local_file(&source, &wrong, options),
            "integrity mismatch",
        );
        assert!(!store.blob_path(&wrong).exists());
        assert!(staging_empty(&store));
        assert_eq!(fs::read(&source).unwrap(), content.as_bytes());
        assert_eq!(mode(&source), 0o640);

        // Non-regular source is rejected.
        let dir_source = tmp.path().join("source-dir");
        fs::create_dir_all(&dir_source).unwrap();
        assert_err_contains(
            store.ingest_local_file(&dir_source, &hash, options),
            "not a regular file",
        );
    }
}

#[test]
fn virtual_path_tree_name_and_exdev_guards() {
    for good in ["a", "a/b.txt", "dir.with.dots/file-1", "x/y/z", "a\\b"] {
        validate_virtual_path(good).unwrap();
    }
    for bad in [
        "", "/abs", "a/", "a//b", ".", "..", "../a", "a/../b", "a\0b",
    ] {
        assert_err_contains(validate_virtual_path(bad), "invalid virtual path");
    }
    for good in ["main", "a1._-", "0tree"] {
        validate_tree_name(good).unwrap();
    }
    let long = "a".repeat(65);
    for bad in ["", "Main", "-a", "../x", "a/b", long.as_str()] {
        assert_err_contains(validate_tree_name(bad), "invalid tree name");
    }
    let tmp = tempfile::tempdir().unwrap();
    let a = tmp.path().join("a");
    write_file(&a, b"x");
    ensure_same_fs(&a, tmp.path()).unwrap();
    if fs::metadata("/proc").unwrap().dev() != fs::metadata(tmp.path()).unwrap().dev() {
        assert_err_contains(ensure_same_fs(&a, Path::new("/proc")), "EXDEV");
    }

    let env2 = Env::new();
    env2.file_entity("main", "keep.txt", b"root symlink guard", 0o644);
    let outside2 = env2.root().join("outside-views");
    write_file(&outside2.join("sentinel.txt"), b"outside sentinel");
    env2.make_symlink(&env2.data_root().join("views"), &outside2);
    let err = env2.fail(&["materialize"]);
    assert!(
        err.contains("symlink") && err.contains("views root"),
        "stderr: {err}"
    );
    assert_eq!(
        fs::read(outside2.join("sentinel.txt")).unwrap(),
        b"outside sentinel"
    );
    assert!(is_symlink(&env2.data_root().join("views")));
}

#[test]
fn blob_gc_keeps_active_protects_young_skips_malformed_and_dry_run_is_clean() {
    let (_tmp, store) = fresh_store();
    let active = put_blob(&store, b"active blob");
    let young = put_blob(&store, b"young orphan blob");
    let old = put_blob(&store, b"old orphan blob");
    let active_path = store.blob_path(&active);
    let young_path = store.blob_path(&young);
    let old_path = store.blob_path(&old);
    set_mtime(&active_path, old_time(7200));
    set_mtime(&young_path, old_time(10));
    set_mtime(&old_path, old_time(7200));

    let staging_young = store.staging_root().join("staging-young.tmp");
    let staging_old = store.staging_root().join("staging-old.tmp");
    write_file(&staging_young, b"young staging");
    write_file(&staging_old, b"old staging");
    set_mtime(&staging_young, old_time(10));
    set_mtime(&staging_old, old_time(7200));
    let staging_subdir = store.staging_root().join("sub");
    fs::create_dir_all(&staging_subdir).unwrap();

    let unexpected = store.blobs_root().join("README.txt");
    write_file(&unexpected, b"keep me");
    set_mtime(&unexpected, old_time(7200));
    let bad_shard = store.blobs_root().join("zz");
    fs::create_dir_all(&bad_shard).unwrap();
    let wrong_name = store.blobs_root().join("aa").join("bb").join("not-a-blob");
    write_file(&wrong_name, b"not a blob");
    set_mtime(&wrong_name, old_time(7200));

    let active_set: HashSet<BlobHash> = [active.clone()].into_iter().collect();
    let orphan_grace = chrono::Duration::seconds(3600);
    let staging_grace = chrono::Duration::seconds(3600);
    let dry = run_blob_gc(&store, &active_set, orphan_grace, staging_grace, true).unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.blobs_scanned, 3);
    assert_eq!(dry.orphan_blobs_found, 1);
    assert_eq!(dry.blobs_deleted, 0);
    assert_eq!(dry.staging_deleted, 0);
    assert_eq!(
        dry.bytes_reclaimed,
        (b"old orphan blob".len() + b"old staging".len()) as u64
    );
    assert!(old_path.is_file() && staging_old.is_file());
    assert!(active_path.is_file() && young_path.is_file());
    assert!(staging_young.is_file() && staging_subdir.is_dir());
    assert!(unexpected.is_file() && bad_shard.is_dir() && wrong_name.is_file());
    let dry_again = run_blob_gc(&store, &active_set, orphan_grace, staging_grace, true).unwrap();
    assert_eq!(dry_again, dry, "dry-run report must be deterministic");

    let real = run_blob_gc(&store, &active_set, orphan_grace, staging_grace, false).unwrap();
    assert!(!real.dry_run);
    assert_eq!(real.blobs_scanned, dry.blobs_scanned);
    assert_eq!(real.orphan_blobs_found, dry.orphan_blobs_found);
    assert_eq!(real.blobs_deleted, 1);
    assert_eq!(real.staging_deleted, 1);
    assert_eq!(real.bytes_reclaimed, dry.bytes_reclaimed);
    assert!(!old_path.exists());
    assert!(!staging_old.exists());
    assert!(active_path.exists() && young_path.exists());
    assert!(staging_young.exists() && staging_subdir.is_dir());
    assert!(unexpected.exists() && bad_shard.is_dir() && wrong_name.exists());
}

#[test]
fn gc_defaults_and_independent_graces() {
    let defaults = GcOptions::default();
    assert!(defaults.enabled);
    assert!(!defaults.prune_orphans);
    assert_eq!(defaults.orphan_grace.num_seconds(), 7 * 24 * 60 * 60);
    assert_eq!(defaults.staging_grace.num_seconds(), 7 * 24 * 60 * 60);
    assert!(!defaults.dry_run);

    let (_tmp, store) = fresh_store();
    let empty: HashSet<BlobHash> = HashSet::new();

    let blob1 = put_blob(&store, b"long blob grace");
    let blob1_path = store.blob_path(&blob1);
    set_mtime(&blob1_path, old_time(200));
    let staging1 = store.staging_root().join("short-staging-grace.tmp");
    write_file(&staging1, b"short staging");
    set_mtime(&staging1, old_time(200));
    let report = run_blob_gc(
        &store,
        &empty,
        chrono::Duration::seconds(1000),
        chrono::Duration::seconds(60),
        false,
    )
    .unwrap();
    assert_eq!(report.orphan_blobs_found, 0);
    assert_eq!(report.blobs_deleted, 0);
    assert_eq!(report.staging_deleted, 1);
    assert!(blob1_path.is_file() && !staging1.exists());

    set_mtime(&blob1_path, old_time(10));
    let blob2 = put_blob(&store, b"short blob grace");
    let blob2_path = store.blob_path(&blob2);
    set_mtime(&blob2_path, old_time(200));
    let staging2 = store.staging_root().join("long-staging-grace.tmp");
    write_file(&staging2, b"long staging");
    set_mtime(&staging2, old_time(200));
    let report = run_blob_gc(
        &store,
        &empty,
        chrono::Duration::seconds(60),
        chrono::Duration::seconds(1000),
        false,
    )
    .unwrap();
    assert_eq!(report.orphan_blobs_found, 1);
    assert_eq!(report.blobs_deleted, 1);
    assert_eq!(report.staging_deleted, 0);
    assert!(!blob2_path.exists() && staging2.is_file());
}

#[test]
fn gc_protects_current_and_historical_version_blobs() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let (id, h1, p1) = env.file_entity("main", "doc.txt", b"version one", 0o644);
    let h2 = put_blob(&env.store, b"version two");
    env.db
        .ensure_blob(&h2, b"version two".len() as u64)
        .unwrap();
    let (_, version) = env
        .db
        .replace_entity_blob(
            &id,
            &h2,
            b"version two".len() as u64,
            Some(&file_meta(0o644)),
        )
        .unwrap();
    assert_eq!(version, 2);
    let p2 = env.store.blob_path(&h2);
    set_mtime(&p1, old_time(120));
    set_mtime(&p2, old_time(120));
    let opts = GcOptions {
        enabled: true,
        prune_orphans: false,
        orphan_grace: chrono::Duration::seconds(60),
        staging_grace: chrono::Duration::seconds(60),
        dry_run: false,
    };
    let report = run_gc_with_db(&env.db, &env.store, &opts).unwrap();
    assert_eq!(report.orphan_blobs_found, 0);
    assert_eq!(report.blobs_deleted, 0);
    assert!(p1.is_file() && p2.is_file());
    assert!(env.db.get_blob(&h1).unwrap().is_some());
    assert!(env.db.get_blob(&h2).unwrap().is_some());
}

#[test]
fn gc_reconciles_missing_blobs_and_preserves_young_and_non_regular_paths() {
    let env = Env::new();
    let missing = hash_of(b"gone");
    let young = put_blob(&env.store, b"kept");
    let link = hash_of(b"link");
    let dir = hash_of(b"dirs");
    for hash in [&missing, &young, &link, &dir] {
        env.db.ensure_blob(hash, 4).unwrap();
    }
    let link_path = env.store.blob_path(&link);
    env.make_symlink(&link_path, &env.root().join("missing-target"));
    fs::create_dir_all(env.store.blob_path(&dir)).unwrap();
    sql_exec(
        env.sqlite_path(),
        &format!(
            "INSERT INTO mirror_state (source_id, rel_path, size, mtime, blob_hash, updated_at)
         SELECT 'src', 'gone', size, created_at, hash, created_at FROM blobs WHERE hash = '{}'",
            missing.as_str()
        ),
    );
    let mut opts = GcOptions {
        dry_run: true,
        orphan_grace: chrono::Duration::hours(1),
        ..GcOptions::default()
    };
    let preview = run_gc_with_db(&env.db, &env.store, &opts).unwrap();
    assert_eq!(preview.db_blobs_removed, 0);
    assert!(env.db.get_blob(&missing).unwrap().is_some());
    assert!(env.db.get_mirror_state("src", "gone").unwrap().is_some());

    opts.dry_run = false;
    let report = run_gc_with_db(&env.db, &env.store, &opts).unwrap();
    assert_eq!(report.db_blobs_removed, 1);
    assert_eq!(report.blobs_deleted, 0);
    assert!(env.db.get_blob(&missing).unwrap().is_none());
    assert!(env.db.get_mirror_state("src", "gone").unwrap().is_none());
    for hash in [&young, &link, &dir] {
        assert!(env.db.get_blob(hash).unwrap().is_some());
    }
    assert!(env.store.blob_path(&young).is_file());
    assert!(is_symlink(&link_path));
    assert!(env.store.blob_path(&dir).is_dir());
}

#[test]
fn apply_gc_rechecks_blob_referenced_after_planning() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let hash = put_blob(&env.store, b"back");
    env.db.ensure_blob(&hash, 4).unwrap();
    let path = env.store.blob_path(&hash);
    set_mtime(&path, old_time(120));
    let opts = GcOptions {
        orphan_grace: chrono::Duration::seconds(60),
        ..GcOptions::default()
    };
    let (plan, _) = plan_gc(&env.db, &env.store, &opts).unwrap();
    assert_eq!(plan.orphan_blobs.as_slice(), std::slice::from_ref(&hash));
    assert!(!env.data_root().join("views").exists());
    env.file_entity("main", "back.txt", b"back", 0o644);

    let report = apply_gc(&env.db, &env.store, &plan).unwrap();
    assert_eq!(report.blobs_deleted, 0);
    assert_eq!(report.bytes_reclaimed, 0);
    assert_eq!(report.db_blobs_removed, 0);
    assert_eq!(fs::read(path).unwrap(), b"back");
    assert!(env.db.get_blob(&hash).unwrap().is_some());
}

#[test]
fn ingest_batch_with_verified_refreshes_existing_and_skips_missing_blobs() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let existing = hash_of(b"old");
    let new = hash_of(b"new");
    let missing = hash_of(b"missing");
    env.db.ensure_blob(&existing, 3).unwrap();
    sql_exec(
        env.sqlite_path(),
        "UPDATE blobs SET verified_at = '2020-01-01T00:00:00Z'",
    );
    let before = env.db.get_blob(&existing).unwrap().unwrap();
    let item = IngestBatchItem {
        tree_name: "main".into(),
        virtual_path: "new.txt".into(),
        kind: EntityKind::File,
        blob_hash: Some(new.clone()),
        blob_size: Some(3),
        meta_json: file_meta(0o644),
        source_id: None,
        rel_path: None,
        clue: None,
    };
    let result = env
        .db
        .ingest_batch_with_verified(&[item], &[existing.clone(), new.clone(), missing.clone()])
        .unwrap();
    assert_eq!(result.blobs_created, 1);
    assert_eq!(result.entities_created, 1);
    let inserted = env.db.get_blob(&new).unwrap().unwrap();
    let refreshed = env.db.get_blob(&existing).unwrap().unwrap();
    assert!(refreshed.verified_at > before.verified_at);
    assert_eq!(refreshed.verified_at, inserted.created_at);
    assert_eq!(inserted.verified_at, inserted.created_at);
    assert!(env.db.get_blob(&missing).unwrap().is_none());
}

#[test]
fn gc_dry_run_prune_orphans_matches_apply_and_writes_nothing() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let (active_id, shared_hash, shared_path) =
        env.file_entity("main", "keep.txt", b"shared bytes", 0o644);
    let (orphan_shared_id, orphan_shared_hash, _) =
        env.file_entity("main", "orphan-shared.txt", b"shared bytes", 0o644);
    assert_eq!(shared_hash, orphan_shared_hash);
    env.db
        .remove_tree_entry("main", "orphan-shared.txt")
        .unwrap();

    let (orphan_excl_id, hist_hash, hist_path) =
        env.file_entity("main", "orphan-excl.txt", b"orphan history", 0o644);
    let excl_bytes = b"orphan exclusive";
    let excl_hash = put_blob(&env.store, excl_bytes);
    env.db
        .ensure_blob(&excl_hash, excl_bytes.len() as u64)
        .unwrap();
    let (_, version) = env
        .db
        .replace_entity_blob(
            &orphan_excl_id,
            &excl_hash,
            excl_bytes.len() as u64,
            Some(&file_meta(0o644)),
        )
        .unwrap();
    assert_eq!(version, 2);
    let excl_path = env.store.blob_path(&excl_hash);
    env.db.remove_tree_entry("main", "orphan-excl.txt").unwrap();

    set_mtime(&shared_path, old_time(120));
    set_mtime(&hist_path, old_time(120));
    set_mtime(&excl_path, old_time(120));
    sql_exec(
        env.sqlite_path(),
        &format!(
            "UPDATE entities SET created_at = '2020-01-01T00:00:00Z', updated_at = '2020-01-01T00:00:00Z', detached_at = '2020-01-01T00:00:00Z' WHERE id IN ('{orphan_shared_id}', '{orphan_excl_id}');"
        ),
    );

    assert!(!env.data_root().join("views").exists());
    env.ok(&[
        "--orphan-grace-secs",
        "60",
        "--staging-grace-secs",
        "60",
        "gc",
        "--dry-run",
        "--prune-orphans",
    ]);
    assert!(!env.data_root().join("views").exists());
    assert!(shared_path.is_file() && hist_path.is_file() && excl_path.is_file());
    assert!(env.db.get_entity(&orphan_excl_id).unwrap().is_some());
    assert!(env.db.get_blob(&hist_hash).unwrap().is_some());
    assert!(env.db.get_blob(&excl_hash).unwrap().is_some());

    let opts = GcOptions {
        enabled: true,
        prune_orphans: true,
        orphan_grace: chrono::Duration::seconds(60),
        staging_grace: chrono::Duration::seconds(60),
        dry_run: true,
    };
    let (plan, report) = plan_gc(&env.db, &env.store, &opts).unwrap();
    assert_eq!(plan.orphan_total, 2);
    assert_eq!(plan.eligible_orphan_entities.len(), 2);
    assert!(plan.eligible_orphan_entities.contains(&orphan_shared_id));
    assert!(plan.eligible_orphan_entities.contains(&orphan_excl_id));
    assert_eq!(plan.orphan_blobs.len(), 2);
    assert!(plan.orphan_blobs.contains(&hist_hash));
    assert!(plan.orphan_blobs.contains(&excl_hash));
    assert!(!plan.orphan_blobs.contains(&shared_hash));
    assert_eq!(
        plan.orphan_blob_bytes,
        (b"orphan history".len() + excl_bytes.len()) as u64
    );
    assert!(plan.stale_staging.is_empty());
    assert!(report.dry_run);
    assert_eq!(report.blobs_scanned, 3);
    assert_eq!(report.orphan_entities_total, 2);
    assert_eq!(report.orphan_entities_eligible, 2);
    assert_eq!(report.orphan_entities_pruned, 0);
    assert_eq!(report.orphan_blobs_found, 2);
    assert_eq!(report.blobs_deleted, 0);
    assert_eq!(report.db_blobs_removed, 0);
    assert_eq!(report.bytes_reclaimed, plan.orphan_blob_bytes);
    // Dry-run performed zero filesystem writes.
    assert!(!env.data_root().join("views").exists());
    assert!(shared_path.is_file() && hist_path.is_file() && excl_path.is_file());
    assert!(env.db.get_entity(&orphan_excl_id).unwrap().is_some());
    assert!(env.db.get_entity(&orphan_shared_id).unwrap().is_some());
    assert!(env.db.get_blob(&hist_hash).unwrap().is_some());
    assert!(env.db.get_blob(&excl_hash).unwrap().is_some());

    let apply_opts = GcOptions {
        dry_run: false,
        ..opts.clone()
    };
    let real = run_gc_with_db(&env.db, &env.store, &apply_opts).unwrap();
    assert!(!real.dry_run);
    assert_eq!(real.orphan_entities_total, plan.orphan_total);
    assert_eq!(
        real.orphan_entities_eligible,
        plan.eligible_orphan_entities.len()
    );
    assert_eq!(real.orphan_entities_pruned, 2);
    assert_eq!(real.orphan_blobs_found, plan.orphan_blobs.len());
    assert_eq!(real.blobs_deleted, 2);
    assert_eq!(real.db_blobs_removed, 2);
    assert_eq!(real.bytes_reclaimed, plan.orphan_blob_bytes);
    assert_eq!(real.blobs_scanned, report.blobs_scanned);
    assert!(!hist_path.exists() && !excl_path.exists() && shared_path.is_file());
    assert!(env.db.get_entity(&orphan_excl_id).unwrap().is_none());
    assert!(env.db.get_entity(&orphan_shared_id).unwrap().is_none());
    assert!(env.db.get_entity(&active_id).unwrap().is_some());
    assert!(env.db.get_blob(&hist_hash).unwrap().is_none());
    assert!(env.db.get_blob(&excl_hash).unwrap().is_none());
    assert!(env.db.get_blob(&shared_hash).unwrap().is_some());
    let active_view = env.view_path("main", "keep.txt");
    assert!(active_view.is_file());
    assert_eq!(ino_of(&active_view), ino_of(&shared_path));
    assert!(!env.view_path("main", "orphan-shared.txt").exists());
    assert!(!env.view_path("main", "orphan-excl.txt").exists());
}

#[test]
fn gc_aborts_before_deleting_when_projection_fails() {
    let env = Env::new();
    env.db.create_tree("broken").unwrap();
    let orphan = put_blob(&env.store, b"should survive failed gc");
    let orphan_path = env.store.blob_path(&orphan);
    set_mtime(&orphan_path, old_time(7200));
    let staging = env.data_root().join("staging/old.tmp");
    write_file(&staging, b"old staging");
    set_mtime(&staging, old_time(7200));
    let outside = env.root().join("outside-views");
    write_file(&outside.join("sentinel.txt"), b"outside sentinel");
    let views = env.data_root().join("views");
    fs::create_dir_all(&views).unwrap();
    let broken_link = views.join("broken");
    env.make_symlink(&broken_link, &outside);

    let opts = GcOptions {
        enabled: true,
        prune_orphans: true,
        orphan_grace: chrono::Duration::seconds(60),
        staging_grace: chrono::Duration::seconds(60),
        dry_run: false,
    };
    assert_err_contains(run_gc_with_db(&env.db, &env.store, &opts), "symlink");
    assert!(orphan_path.is_file());
    assert!(staging.is_file());
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside sentinel"
    );
    assert!(is_symlink(&broken_link));
}

#[test]
fn dropzone_dedup_verifies_existing_blob_and_rejects_corrupted_target() {
    let tmp = tempfile::tempdir().unwrap();
    let store = BlobStore::new(tmp.path().join("data")).unwrap();
    let content = b"healthy dropzone content";
    let hash = put_blob(&store, content);
    let blob = store.blob_path(&hash);
    assert_eq!(mode(&blob), 0o444);

    // Corrupt the stored blob while preserving its size.
    fs::set_permissions(&blob, fs::Permissions::from_mode(0o644)).unwrap();
    let corrupted = vec![b'X'; content.len()];
    fs::write(&blob, &corrupted).unwrap();
    fs::set_permissions(&blob, fs::Permissions::from_mode(0o444)).unwrap();
    assert_eq!(fs::metadata(&blob).unwrap().len() as usize, content.len());
    assert_eq!(fs::read(&blob).unwrap(), corrupted);

    let source = tmp.path().join("dropzone-source.bin");
    write_file(&source, content);
    let verify = LocalIngestOptions {
        allow_reflink: true,
        verify_existing_hash: true,
    };
    assert_err_contains(
        store.ingest_local_file(&source, &hash, verify),
        "integrity mismatch",
    );
    assert!(staging_empty(&store));
    assert_eq!(fs::read(&source).unwrap(), content);
    assert_eq!(fs::metadata(&blob).unwrap().len() as usize, content.len());
    assert_eq!(fs::read(&blob).unwrap(), corrupted);
    assert_err_contains(store.verify_blob_sha256(&hash), "integrity mismatch");

    // The unverified fast path reports dedup by design but never overwrites the blob.
    let fast = store
        .ingest_local_file(&source, &hash, LocalIngestOptions::default())
        .unwrap();
    assert_eq!(fast.method, IngestMethod::Deduplicated);
    assert_eq!(fast.size as usize, content.len());
    assert_eq!(fs::read(&blob).unwrap(), corrupted);
    assert!(staging_empty(&store));
}

#[test]
fn blob_store_open_existing_rejects_symlinked_staging_root() {
    let tmp = tempfile::tempdir().unwrap();
    let data_root = tmp.path().join("data");
    {
        let store = BlobStore::new(&data_root).unwrap();
        assert!(store.staging_root().is_dir());
    }
    fs::remove_dir(data_root.join("staging")).unwrap();
    let outside = tmp.path().join("outside-staging");
    fs::create_dir_all(&outside).unwrap();
    write_file(&outside.join("sentinel.txt"), b"outside sentinel");
    symlink(&outside, data_root.join("staging")).unwrap();

    let err = assert_err_contains(BlobStore::open_existing(&data_root), "staging");
    assert!(
        err.contains("Not a directory")
            || err.contains("symbolic link")
            || err.contains("Too many levels"),
        "unexpected error: {err}"
    );
    assert!(is_symlink(&data_root.join("staging")));
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside sentinel"
    );
}

#[test]
fn store_existing_flock_blocks_second_writer_until_release() {
    let env = Env::new();
    let data_root = env.data_root().to_path_buf();
    let sqlite = env.sqlite_path().to_path_buf();
    let holder = Store::open_paths(&data_root, &sqlite, None, OpenMode::Existing).unwrap();
    assert_eq!(holder.store_id.len(), 32);

    let (ready_tx, ready_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        ready_tx.send(()).unwrap();
        let started = Instant::now();
        let store = Store::open_paths(&data_root, &sqlite, None, OpenMode::Existing).unwrap();
        done_tx.send(started.elapsed()).unwrap();
        drop(store);
    });
    ready_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("second thread did not start");
    thread::sleep(Duration::from_millis(300));
    assert!(
        done_rx.try_recv().is_err(),
        "second Store(Existing) must block while first holds flock"
    );
    drop(holder);
    let waited = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("second Store(Existing) did not open after lock release");
    assert!(
        waited >= Duration::from_millis(250),
        "second Store(Existing) did not block: {waited:?}"
    );
    handle.join().unwrap();
}

#[test]
fn cli_gc_projects_first_deletes_views_and_blobs_honors_dry_run_and_aborts_on_failure() {
    let env = Env::new();
    let (_, _, active_blob) = env.file_entity("main", "active.txt", b"gc active blob", 0o644);
    let (stale_id, stale_hash, stale_blob) =
        env.file_entity("main", "stale.txt", b"gc stale blob", 0o644);
    set_mtime(&stale_blob, old_time(120));
    env.ok(&["materialize", "--tree", "main"]);
    assert!(env.view_path("main", "stale.txt").exists());

    env.db.remove_tree_entry("main", "stale.txt").unwrap();
    // Even if created long ago, a freshly detached entity must be protected when grace > 0.
    sql_exec(
        env.sqlite_path(),
        &format!(
            "UPDATE entities SET created_at = '1970-01-01T00:00:00Z' WHERE id = '{stale_id}';"
        ),
    );
    env.ok(&[
        "--orphan-grace-secs",
        "3600",
        "--staging-grace-secs",
        "3600",
        "gc",
        "--prune-orphans",
    ]);
    assert!(
        env.db.get_entity(&stale_id).unwrap().is_some(),
        "freshly detached entity must be protected by orphan grace"
    );
    assert!(stale_blob.is_file());
    assert!(
        !env.view_path("main", "stale.txt").exists(),
        "gc must project views before deleting"
    );

    sql_exec(
        env.sqlite_path(),
        &format!(
            "UPDATE entities SET updated_at = '1970-01-01T00:00:00Z', detached_at = '1970-01-01T00:00:00Z' WHERE id = '{stale_id}';"
        ),
    );
    let old_staging = env.data_root().join("staging/old.tmp");
    write_file(&old_staging, b"old staging");
    set_mtime(&old_staging, old_time(120));

    env.ok(&[
        "--orphan-grace-secs",
        "60",
        "--staging-grace-secs",
        "60",
        "gc",
        "--prune-orphans",
    ]);
    assert!(!env.view_path("main", "stale.txt").exists());
    assert!(!stale_blob.exists());
    assert!(env.db.get_entity(&stale_id).unwrap().is_none());
    assert!(
        env.db.get_blob(&stale_hash).unwrap().is_none(),
        "GC must delete SQLite blobs row for physically deleted blob"
    );
    assert!(!old_staging.exists());
    let active_view = env.view_path("main", "active.txt");
    assert_eq!(ino_of(&active_view), ino_of(&active_blob));
    assert!(active_blob.is_file());

    // CLI gc --dry-run must not materialize new views or delete any blob/staging.
    env.file_entity("main", "pending.txt", b"gc pending", 0o644);
    let doomed = put_blob(&env.store, b"doomed old orphan");
    let doomed_path = env.store.blob_path(&doomed);
    set_mtime(&doomed_path, old_time(120));
    let young_staging = env.data_root().join("staging/young.tmp");
    write_file(&young_staging, b"young staging");
    env.ok(&[
        "--orphan-grace-secs",
        "60",
        "--staging-grace-secs",
        "60",
        "gc",
        "--dry-run",
    ]);
    assert!(!env.view_path("main", "pending.txt").exists());
    assert!(doomed_path.exists());
    assert!(young_staging.exists());

    // Projection failure aborts GC before deleting blobs/entities or staging.
    env.db.create_tree("broken").unwrap();
    let outside = env.root().join("outside-views");
    write_file(&outside.join("sentinel.txt"), b"outside sentinel");
    let views = env.data_root().join("views");
    env.make_symlink(&views.join("broken"), &outside);
    let err = env.fail(&[
        "--orphan-grace-secs",
        "0",
        "--staging-grace-secs",
        "0",
        "gc",
    ]);
    assert!(
        err.contains("materialize") || err.contains("symlink"),
        "stderr: {err}"
    );
    assert!(
        doomed_path.is_file(),
        "GC must not delete blobs after materialize error"
    );
    assert!(young_staging.is_file());
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside sentinel"
    );
    assert!(is_symlink(&views.join("broken")));

    env.ok(&["--gc-enabled", "false", "gc"]);
    assert!(doomed_path.is_file());
    assert!(young_staging.is_file());
}

#[test]
fn gc_clears_mirror_state_so_detached_and_gc_deleted_mirror_file_reingests() {
    let env = Env::new();
    env.db.create_tree("mirror").unwrap();
    let src = env.source_dir("mirror-gc");
    let src_file = src.join("photo.bin");
    write_file(&src_file, b"mirror gc content");
    set_mtime(&src_file, old_time(300));

    let cfg = mirror("m-gc", "mirror", &src, 0);
    let first = ingest_source(&env.db, &env.store, &cfg).unwrap();
    assert_eq!(first.files_ingested, 1);
    let hash = hash_of(b"mirror gc content");
    let blob_path = env.store.blob_path(&hash);
    assert!(blob_path.is_file());
    assert!(env
        .db
        .get_mirror_state("m-gc", "photo.bin")
        .unwrap()
        .is_some());

    // Remove from tree, expire grace, and run full CLI gc --prune-orphans.
    env.db.remove_tree_entry("mirror", "photo.bin").unwrap();
    sql_exec(
        env.sqlite_path(),
        "UPDATE entities SET updated_at = '2020-01-01T00:00:00Z', detached_at = '2020-01-01T00:00:00Z';",
    );
    set_mtime(&blob_path, old_time(300));
    env.ok(&[
        "--orphan-grace-secs",
        "60",
        "--staging-grace-secs",
        "60",
        "gc",
        "--prune-orphans",
    ]);
    assert!(!blob_path.exists());
    assert!(env.db.get_blob(&hash).unwrap().is_none());
    assert!(
        env.db
            .get_mirror_state("m-gc", "photo.bin")
            .unwrap()
            .is_none(),
        "GC must clear mirror_state rows pointing to deleted blobs"
    );

    // Subsequent mirror scan of the unchanged file must NOT skip it.
    let reingest = ingest_source(&env.db, &env.store, &cfg).unwrap();
    assert_eq!(reingest.files_ingested, 1);
    assert!(blob_path.is_file());
    assert_eq!(
        fs::read(env.view_path("mirror", "photo.bin")).unwrap(),
        b"mirror gc content"
    );
}

#[test]
fn cli_config_precedence_env_toml_defaults() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let write_toml = |name: &str, data_root: &Path, with_sqlite: bool| -> (PathBuf, PathBuf) {
        let cfg = root.join(name);
        let sqlite = data_root.join("custom.sqlite");
        let paths = if with_sqlite {
            format!(
                "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n",
                data_root.display(),
                sqlite.display()
            )
        } else {
            format!("[paths]\ndata_root = \"{}\"\n", data_root.display())
        };
        write_file(&cfg, paths.as_bytes());
        (cfg, sqlite)
    };
    let cli_root = root.join("cli-data");
    let env_root = root.join("env-data");
    let toml_root = root.join("toml-data");
    let other_root = root.join("other-data");
    let (toml_cfg, toml_sqlite) = write_toml("toml.toml", &toml_root, true);
    let (other_cfg, _other_sqlite) = write_toml("other.toml", &other_root, true);
    let env_cfg_root = root.join("env-cfg-data");
    let (env_cfg, _) = write_toml("env.toml", &env_cfg_root, false);

    let cli_sqlite = cli_root.join("cli.sqlite");
    let mut c = snow_cmd();
    c.current_dir(root)
        .args([
            "--config",
            toml_cfg.to_str().unwrap(),
            "--data-root",
            cli_root.to_str().unwrap(),
            "--sqlite-path",
            cli_sqlite.to_str().unwrap(),
            "migrate",
        ])
        .env("SNOWSTOR_CONFIG", &other_cfg)
        .env("SNOWSTOR_DATA_ROOT", &env_root)
        .env("SNOWSTOR_SQLITE_PATH", env_root.join("env.sqlite"));
    assert_success(&c.output().unwrap(), "config cli precedence");
    assert!(cli_sqlite.is_file());
    assert!(!env_root.exists() && !toml_root.exists() && !other_root.exists());

    let mut c = snow_cmd();
    c.current_dir(root)
        .args(["--config", toml_cfg.to_str().unwrap(), "migrate"])
        .env("SNOWSTOR_CONFIG", &other_cfg);
    assert_success(&c.output().unwrap(), "config explicit over env config");
    assert!(toml_sqlite.is_file() && !other_root.exists());

    let mut c = snow_cmd();
    c.current_dir(root)
        .arg("migrate")
        .env("SNOWSTOR_CONFIG", &env_cfg)
        .env("SNOWSTOR_DATA_ROOT", &env_root);
    assert_success(&c.output().unwrap(), "env over config");
    assert!(env_root.join("snowstor.sqlite").is_file());
    assert!(!env_cfg_root.exists());

    let mut c = snow_cmd();
    c.current_dir(root)
        .arg("migrate")
        .env("SNOWSTOR_SQLITE_PATH", root.join("env.sqlite"));
    assert_success(&c.output().unwrap(), "env sqlite path");
    assert!(root.join("env.sqlite").is_file());

    let default_cwd = root.join("default-cwd");
    fs::create_dir_all(&default_cwd).unwrap();
    let mut c = snow_cmd();
    c.current_dir(&default_cwd).arg("migrate");
    assert_success(&c.output().unwrap(), "config default");
    assert!(default_cwd.join("snowstor-data/snowstor.sqlite").is_file());
}
