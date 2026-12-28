mod common;

use std::ffi::OsStr;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use common::*;
use snowstor::{
    ingest_all, ingest_source, materialize_tree, AppConfig, EntityKind, ResolvedTreeEntry,
    SourceMode,
};

fn tree_entry(env: &Env, tree: &str, vpath: &str) -> Option<ResolvedTreeEntry> {
    env.db
        .list_tree_entries(tree, Some(vpath))
        .unwrap()
        .into_iter()
        .find(|entry| entry.virtual_path == vpath)
}

fn entity_id_at(env: &Env, tree: &str, vpath: &str) -> Option<String> {
    tree_entry(env, tree, vpath)
        .and_then(|entry| entry.entity)
        .map(|entity| entity.id)
}

#[test]
fn dropzone_respects_cooldown_deletes_sources_materializes_and_skips_junk() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("drop");
    let hello = src.join("docs/hello.txt");
    write_file(&hello, b"hello dropzone");
    fs::set_permissions(&hello, fs::Permissions::from_mode(0o640)).unwrap();
    set_mtime(&hello, old_time(120));
    let fresh = src.join("fresh.txt");
    write_file(&fresh, b"fresh file");
    let junk_names = [
        ".syncthing.tmp",
        "~syncthing~x",
        "._res",
        ".stfolder",
        ".stignore",
        ".stversions",
        ".DS_Store",
        "Thumbs.db",
        "thumbs.DB",
    ];
    for name in junk_names {
        write_file(&src.join(name), b"junk");
    }
    write_file(&src.join("sub/.DS_Store"), b"nested junk");

    let source = dropzone("drop", "main", &src, 10);
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.source_id, "drop");
    assert_eq!(report.mode, SourceMode::Dropzone);
    assert_eq!(report.tree, "main");
    assert_eq!(report.files_ingested, 1);
    assert_eq!(report.files_deduped, 0);
    assert_eq!(report.symlinks_ingested, 0);
    // 10 ignored junk names + 1 fresh file still inside cooldown.
    assert_eq!(report.files_skipped, junk_names.len() + 2);
    assert_eq!(report.empty_dirs_ingested, 2);
    assert_eq!(report.batches_committed, 1);
    assert_eq!(report.sources_deleted, 1);
    assert_eq!(report.delete_warnings, 0);
    assert!(report.materialized);
    assert!(!hello.exists(), "committed dropzone source must be deleted");
    assert!(fresh.exists(), "cooling source must be kept");
    for name in junk_names {
        assert!(src.join(name).exists(), "ignored file removed: {name}");
    }
    assert!(src.join("sub/.DS_Store").exists());
    assert!(src.join("docs").is_dir(), "删源后目录重新进入冷却期");

    let hash = hash_of(b"hello dropzone");
    let blob = env.store.blob_path(&hash);
    assert_eq!(mode(&blob), 0o444);
    assert_eq!(fs::read(&blob).unwrap(), b"hello dropzone");
    let view = env.view_path("main", "docs/hello.txt");
    assert_eq!(ino_of(&view), ino_of(&blob));
    assert_eq!(fs::read(&view).unwrap(), b"hello dropzone");
    let entity_id =
        entity_id_at(&env, "main", "docs/hello.txt").expect("entry must reference an entity");
    let clues = env.db.list_ingest_clues(&entity_id).unwrap();
    assert_eq!(clues.len(), 1);
    assert!(clues[0].orig_path.ends_with("hello.txt"));

    set_mtime(&fresh, old_time(120));
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.files_ingested, 1);
    assert_eq!(report.sources_deleted, 1);
    assert!(!fresh.exists());
    assert!(env.view_path("main", "fresh.txt").is_file());
    assert_eq!(
        fs::read(env.view_path("main", "fresh.txt")).unwrap(),
        b"fresh file"
    );
}

#[test]
fn dropzone_symlinks_batch_limits_and_missing_tree_preserve_sources() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("batch");
    write_file(&src.join("f1.txt"), b"batch one");
    write_file(&src.join("f2.txt"), b"batch two");
    set_mtime(&src.join("f1.txt"), old_time(120));
    set_mtime(&src.join("f2.txt"), old_time(120));
    let mut source = dropzone("batch", "main", &src, 0);
    source.batch_max_files = 1;
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.files_ingested, 2);
    assert_eq!(report.batches_committed, 2);
    assert_eq!(report.sources_deleted, 2);
    assert_eq!(report.delete_warnings, 0);
    assert!(!src.join("f1.txt").exists() && !src.join("f2.txt").exists());

    let outside = env.root().join("outside-link-target");
    write_file(&outside, b"outside target content");
    let link = src.join("sym");
    env.make_symlink(&link, &outside);
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.symlinks_ingested, 1);
    assert_eq!(report.sources_deleted, 1);
    assert!(!is_symlink(&link) && !link.exists());
    assert_eq!(fs::read(&outside).unwrap(), b"outside target content");
    let entry = tree_entry(&env, "main", "sym").unwrap();
    let entity = entry.entity.unwrap();
    assert_eq!(entity.kind, EntityKind::Symlink);
    assert!(entity.blob_hash.is_none());
    assert_eq!(
        entity.meta.symlink_target.as_deref(),
        Some(outside.to_str().unwrap())
    );
    let view_link = env.view_path("main", "sym");
    assert!(is_symlink(&view_link));
    assert_eq!(fs::read_link(&view_link).unwrap(), outside);

    let keep = src.join("keep.txt");
    write_file(&keep, b"keep source on failure");
    set_mtime(&keep, old_time(120));
    let missing = dropzone("dangling", "missing-tree", &src, 0);
    let err = error_text(ingest_source(&env.db, &env.store, &missing));
    assert!(err.contains("does not exist"), "unexpected error: {err}");
    assert!(keep.exists(), "missing-tree failure must preserve source");
}

#[test]
fn mirror_ingest_skips_unchanged_never_modifies_source_and_appends_versions() {
    let env = Env::new();
    env.db.create_tree("m").unwrap();
    let src = env.source_dir("mirror-src");
    let a = src.join("a.txt");
    write_file(&a, b"mirror one");
    fs::set_permissions(&a, fs::Permissions::from_mode(0o640)).unwrap();
    set_mtime(&a, old_time(120));
    let b = src.join("sub/b.txt");
    write_file(&b, b"mirror b");
    set_mtime(&b, old_time(120));
    env.make_symlink(&src.join("link"), &a);
    let before = fs::metadata(&a).unwrap();
    let source = mirror("m-src", "m", &src, 0);
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.files_ingested, 2);
    assert_eq!(report.symlinks_ingested, 1);
    assert_eq!(report.sources_deleted, 0);
    assert_eq!(report.delete_warnings, 0);
    assert_eq!(report.empty_dirs_ingested, 1);
    assert!(report.materialized);
    let after = fs::metadata(&a).unwrap();
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.modified().unwrap(), before.modified().unwrap());
    assert_eq!(mode(&a), 0o640);
    assert_eq!(fs::read(&a).unwrap(), b"mirror one");
    let hash1 = hash_of(b"mirror one");
    let blob1 = env.store.blob_path(&hash1);
    assert_eq!(mode(&blob1), 0o444);
    assert_ne!(ino_of(&a), ino_of(&blob1));
    assert_eq!(fs::metadata(&a).unwrap().nlink(), 1);
    let state = env.db.get_mirror_state("m-src", "a.txt").unwrap().unwrap();
    assert_eq!(state.blob_hash, hash1);
    assert_eq!(state.size, 10);
    assert_eq!(ino_of(&env.view_path("m", "a.txt")), ino_of(&blob1));
    let first_entity = entity_id_at(&env, "m", "a.txt").unwrap();

    // Sabotage views/m with a symlink to prove an idle 0-change mirror scan
    // skips materialize_tree completely instead of walking views/ every poll.
    let views_m = env.data_root().join("views/m");
    let views_backup = env.root().join("views-m-backup");
    fs::rename(&views_m, &views_backup).unwrap();
    env.make_symlink(&views_m, env.root());

    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.files_ingested, 0);
    assert_eq!(report.files_deduped, 0);
    assert!(report.files_skipped >= 2, "report: {report:?}");
    assert!(!report.materialized, "0-change scan must not touch views");
    assert!(is_symlink(&views_m));
    assert_eq!(fs::read(&a).unwrap(), b"mirror one");
    assert_eq!(mode(&a), 0o640);

    fs::remove_file(&views_m).unwrap();
    fs::rename(&views_backup, &views_m).unwrap();

    write_file(&a, b"mirror two updated");
    set_mtime(&a, old_time(100));
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.files_ingested, 1);
    assert!(report.files_skipped >= 1);
    assert!(report.materialized);
    assert_eq!(fs::read(&a).unwrap(), b"mirror two updated");
    assert_eq!(mode(&a), 0o640);
    assert_eq!(fs::metadata(&a).unwrap().nlink(), 1);
    let second_entity = entity_id_at(&env, "m", "a.txt").unwrap();
    assert_eq!(second_entity, first_entity);
    assert_eq!(env.db.list_entity_versions(&first_entity).unwrap().len(), 2);
    let hash2 = hash_of(b"mirror two updated");
    assert_eq!(
        env.db
            .get_mirror_state("m-src", "a.txt")
            .unwrap()
            .unwrap()
            .blob_hash,
        hash2
    );
    assert_eq!(
        ino_of(&env.view_path("m", "a.txt")),
        ino_of(&env.store.blob_path(&hash2))
    );
}

#[test]
fn ingest_commits_and_unlinks_batch_even_if_final_materialize_fails() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("drop-fail");
    let file = src.join("nested/keep.txt");
    write_file(&file, b"materialize-failure-content");
    set_mtime(&file, old_time(120));
    let views = env.data_root().join("views");
    fs::create_dir_all(&views).unwrap();
    let outside = env.root().join("outside-view");
    write_file(&outside.join("sentinel.txt"), b"outside sentinel");
    let broken = views.join("main");
    env.make_symlink(&broken, &outside);
    let source = dropzone("fail", "main", &src, 0);
    let err = error_text(ingest_source(&env.db, &env.store, &source));
    assert!(
        err.contains("materialize") || err.contains("symlink"),
        "unexpected error: {err}"
    );
    // Batch was durably committed (syncfs + SQLite) and unlinked so it will not be re-ingested.
    assert!(!file.exists(), "committed batch source must be unlinked");
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside sentinel"
    );
    assert_eq!(fs::read_link(&broken).unwrap(), outside);
    assert!(tree_entry(&env, "main", "nested/keep.txt").is_some());
    let blob_path = env
        .store
        .blob_path(&hash_of(b"materialize-failure-content"));
    assert_eq!(
        fs::read(&blob_path).unwrap(),
        b"materialize-failure-content"
    );

    // Repairing views/ and running materialize_tree projects the committed blob directly.
    fs::remove_file(&broken).unwrap();
    materialize_tree(&env.db, &env.store, "main", false).unwrap();
    let view = env.view_path("main", "nested/keep.txt");
    assert_eq!(fs::read(&view).unwrap(), b"materialize-failure-content");
    assert_eq!(ino_of(&view), ino_of(&blob_path));
}

#[test]
fn dropzone_cleanup_empty_dirs_does_not_follow_symlinks_or_ignored_dirs() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("cleanup");
    write_file(&src.join("nested/keep.txt"), b"nested content");
    set_mtime(&src.join("nested/keep.txt"), old_time(120));
    write_file(&src.join("keepdir/.DS_Store"), b"ignored junk");
    fs::create_dir_all(src.join("emptydir")).unwrap();
    age_dir(&src.join("emptydir"));
    let outside = env.root().join("outside-cleanup");
    write_file(&outside.join("sentinel.txt"), b"outside sentinel");
    env.make_symlink(&src.join("linkdir"), &outside);
    // Fresh symlink is still inside cooldown, so it survives the unlink phase
    // and exercises empty-directory cleanup without following symlinks.
    let source = dropzone("cleanup", "main", &src, 10);
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.files_ingested, 1);
    assert_eq!(report.sources_deleted, 1);
    assert!(src.join("nested").is_dir());
    assert!(!src.join("emptydir").exists());
    assert_eq!(
        fs::read(src.join("keepdir/.DS_Store")).unwrap(),
        b"ignored junk"
    );
    assert!(is_symlink(&src.join("linkdir")));
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside sentinel"
    );
}

#[test]
fn dropzone_dedup_recovers_blob_missing_from_database() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let payload = b"recovered blob";
    // 模拟物理 Blob 已落盘、SQLite 事务尚未提交时崩溃。
    let hash = put_blob(&env.store, payload);
    assert!(env.db.get_blob(&hash).unwrap().is_none());
    let src = env.source_dir("drop");
    let file = src.join("recover.txt");
    write_file(&file, payload);
    let source = dropzone("drop", "main", &src, 0);

    // 在刷新校验时间时强制失败，确认同批新增记录也回滚，源文件仍可重试。
    sql_exec(
        env.sqlite_path(),
        "CREATE TRIGGER fail_verify BEFORE UPDATE OF verified_at ON blobs
         BEGIN SELECT RAISE(ABORT, 'forced verification failure'); END;",
    );
    assert_err_contains(
        ingest_source(&env.db, &env.store, &source),
        "forced verification failure",
    );
    assert!(env.db.get_blob(&hash).unwrap().is_none());
    assert!(tree_entry(&env, "main", "recover.txt").is_none());
    assert_eq!(fs::read(&file).unwrap(), payload);

    sql_exec(env.sqlite_path(), "DROP TRIGGER fail_verify");
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.files_deduped, 1);
    assert_eq!(report.batches_committed, 1);
    assert_eq!(report.sources_deleted, 1);
    assert!(!file.exists());
    assert!(env.db.get_blob(&hash).unwrap().is_some());
    assert_eq!(
        fs::read(env.view_path("main", "recover.txt")).unwrap(),
        payload
    );
}

#[test]
fn dropzone_dedup_corrupted_blob_fails_and_preserves_healthy_source() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let payload = b"healthy dropzone payload";
    let hash = put_blob(&env.store, payload);
    env.db.ensure_blob(&hash, payload.len() as u64).unwrap();

    // Silently corrupt the existing blob while keeping its byte size unchanged.
    let blob = env.store.blob_path(&hash);
    assert_eq!(fs::read(&blob).unwrap(), payload);
    fs::set_permissions(&blob, fs::Permissions::from_mode(0o644)).unwrap();
    fs::write(&blob, vec![b'X'; payload.len()]).unwrap();
    fs::set_permissions(&blob, fs::Permissions::from_mode(0o444)).unwrap();

    let src = env.source_dir("dedup-corrupt");
    let source_file = src.join("good.txt");
    write_file(&source_file, payload);
    fs::set_permissions(&source_file, fs::Permissions::from_mode(0o640)).unwrap();
    set_mtime(&source_file, old_time(120));

    let source = dropzone("corrupt", "main", &src, 0);
    let err = error_text(ingest_source(&env.db, &env.store, &source));
    assert!(
        err.contains("integrity mismatch"),
        "unexpected error: {err}"
    );
    assert!(
        source_file.is_file(),
        "corrupted dedup hit must never delete the healthy source"
    );
    assert_eq!(fs::read(&source_file).unwrap(), payload);
    assert_eq!(mode(&source_file), 0o640);
    assert!(tree_entry(&env, "main", "good.txt").is_none());
    assert!(!env.view_path("main", "good.txt").exists());
    assert!(staging_empty(&env.store));
}

#[test]
fn config_safety_defaults_to_mirror_rejects_unknown_fields_and_overlaps() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("cfg-src");
    let file = src.join("keep.txt");
    write_file(&file, b"config safety content");
    set_mtime(&file, old_time(120));

    // 1. Omitting `mode` must default to safe read-only mirror (never deletes sources).
    let mirror_cfg = env.root().join("default-mirror.toml");
    let text = format!(
        "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n\n[[sources]]\nid = \"defaulted\"\ntree = \"main\"\npath = \"{}\"\ncooldown_secs = 0\n",
        env.data_root().display(),
        env.sqlite_path().display(),
        src.display()
    );
    write_file(&mirror_cfg, text.as_bytes());
    let out = env
        .cmd()
        .arg("--config")
        .arg(&mirror_cfg)
        .arg("ingest")
        .output()
        .unwrap();
    let stdout = assert_success(&out, "ingest with defaulted mode");
    assert!(
        stdout.contains("source defaulted (tree main): files=1"),
        "stdout: {stdout}"
    );
    assert!(stdout.contains("sources_deleted=0"), "stdout: {stdout}");
    assert!(
        file.is_file(),
        "omitted mode must default to mirror and preserve the source file"
    );
    assert_eq!(
        fs::read(env.view_path("main", "keep.txt")).unwrap(),
        b"config safety content"
    );
    assert!(tree_entry(&env, "main", "keep.txt").is_some());

    // 2. Typoed/unknown TOML fields must be rejected before any ingest.
    let unknown_cfg = env.root().join("unknown-field.toml");
    let text = format!(
        "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n\n[[sources]]\nid = \"typo\"\ntree = \"main\"\npath = \"{}\"\ncooldwn_secs = 0\n",
        env.data_root().display(),
        env.sqlite_path().display(),
        src.display()
    );
    write_file(&unknown_cfg, text.as_bytes());
    let err = env.fail(&["--config", unknown_cfg.to_str().unwrap(), "ingest"]);
    assert!(err.contains("unknown field"), "stderr: {err}");
    assert!(file.is_file());

    // 3. Overlapping source directories must be rejected before any ingest.
    let a = env.source_dir("overlap-a");
    let nested = a.join("nested");
    fs::create_dir_all(&nested).unwrap();
    let file_a = a.join("a.txt");
    let file_b = nested.join("b.txt");
    write_file(&file_a, b"overlap a");
    write_file(&file_b, b"overlap b");
    set_mtime(&file_a, old_time(120));
    set_mtime(&file_b, old_time(120));
    let overlap_cfg = env.root().join("overlap.toml");
    let text = format!(
        "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n\n[[sources]]\nid = \"ov-a\"\ntree = \"main\"\npath = \"{}\"\n\n[[sources]]\nid = \"ov-b\"\ntree = \"main\"\npath = \"{}\"\n",
        env.data_root().display(),
        env.sqlite_path().display(),
        a.display(),
        nested.display()
    );
    write_file(&overlap_cfg, text.as_bytes());
    let err = env.fail(&["--config", overlap_cfg.to_str().unwrap(), "ingest"]);
    assert!(err.contains("overlaps"), "stderr: {err}");
    assert!(file_a.is_file() && file_b.is_file());
    assert!(tree_entry(&env, "main", "overlap-a/a.txt").is_none());

    // 4. A source directory containing data_root must also be rejected up front.
    let contains_cfg = env.root().join("contains-data-root.toml");
    let text = format!(
        "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n\n[[sources]]\nid = \"parent\"\ntree = \"main\"\npath = \"{}\"\n",
        env.data_root().display(),
        env.sqlite_path().display(),
        env.root().display()
    );
    write_file(&contains_cfg, text.as_bytes());
    let err = env.fail(&["--config", contains_cfg.to_str().unwrap(), "ingest"]);
    assert!(err.contains("overlaps"), "stderr: {err}");
    assert!(err.contains("data_root"), "stderr: {err}");
    assert!(file_a.is_file() && file_b.is_file());
}

#[test]
fn multi_tree_shared_entity_update_refreshes_all_mounted_views() {
    let env = Env::new();
    env.db.create_tree("t1").unwrap();
    env.db.create_tree("t2").unwrap();
    let src = env.source_dir("shared-src");
    let doc = src.join("doc.txt");
    write_file(&doc, b"shared v1");
    set_mtime(&doc, old_time(120));

    let source = mirror("shared", "t1", &src, 0);
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.files_ingested, 1);
    assert!(report.materialized);
    let entity_id = entity_id_at(&env, "t1", "doc.txt").unwrap();
    env.db
        .mount_tree_entry("t2", "copy.txt", Some(&entity_id))
        .unwrap();
    materialize_tree(&env.db, &env.store, "t2", false).unwrap();
    let blob1 = env.store.blob_path(&hash_of(b"shared v1"));
    let view_t1 = env.view_path("t1", "doc.txt");
    let view_t2 = env.view_path("t2", "copy.txt");
    assert_eq!(fs::read(&view_t1).unwrap(), b"shared v1");
    assert_eq!(fs::read(&view_t2).unwrap(), b"shared v1");
    assert_eq!(ino_of(&view_t1), ino_of(&blob1));
    assert_eq!(ino_of(&view_t2), ino_of(&blob1));

    write_file(&doc, b"shared v2 updated");
    set_mtime(&doc, old_time(100));
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.files_ingested, 1);
    assert!(report.materialized);
    let blob2 = env.store.blob_path(&hash_of(b"shared v2 updated"));
    assert_eq!(fs::read(&view_t1).unwrap(), b"shared v2 updated");
    assert_eq!(fs::read(&view_t2).unwrap(), b"shared v2 updated");
    assert_eq!(ino_of(&view_t1), ino_of(&blob2));
    assert_eq!(ino_of(&view_t2), ino_of(&blob2));
    assert_eq!(env.db.list_entity_versions(&entity_id).unwrap().len(), 2);
}

#[test]
fn dropzone_cleanup_preserves_newly_created_uncommitted_empty_dir() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("late-dir");
    let files: Vec<PathBuf> = (0..20).map(|i| src.join(format!("f{i:02}.txt"))).collect();
    for (i, path) in files.iter().enumerate() {
        write_file(path, format!("payload {i}").as_bytes());
        set_mtime(path, old_time(120));
    }
    let mut source = dropzone("late", "main", &src, 0);
    source.batch_max_files = 1;

    let late_dir = src.join("late-empty-dir");
    let first_file = files[0].clone();
    let late_dir_clone = late_dir.clone();
    let creator = std::thread::spawn(move || {
        let start = Instant::now();
        while first_file.exists() {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "ingest never started deleting sources"
            );
            std::thread::yield_now();
        }
        fs::create_dir(&late_dir_clone).unwrap();
    });
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    creator.join().unwrap();

    assert_eq!(report.files_ingested, files.len());
    assert_eq!(report.batches_committed, files.len());
    assert_eq!(report.sources_deleted, files.len());
    for path in &files {
        assert!(
            !path.exists(),
            "committed source left behind: {}",
            path.display()
        );
    }
    assert!(
        late_dir.is_dir(),
        "newly created uncommitted empty dir must not be deleted"
    );
    assert_eq!(fs::read_dir(&late_dir).unwrap().count(), 0);
}

#[test]
fn watch_polls_with_env_interval_ingests_and_exits_gracefully_on_sigint() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("watch-src");
    let config = env.root().join("watch.toml");
    let text = format!(
        "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n\n[ingest]\npoll_interval_secs = 5\n\n[[sources]]\nid = \"watch\"\nmode = \"dropzone\"\ntree = \"main\"\npath = \"{}\"\ncooldown_secs = 0\nsource_host = \"local\"\n",
        env.data_root().display(),
        env.sqlite_path().display(),
        src.display()
    );
    write_file(&config, text.as_bytes());
    let mut child = snow_cmd()
        .arg("--config")
        .arg(&config)
        .arg("watch")
        .env("SNOWSTOR_POLL_INTERVAL_SECS", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let file = src.join("watched.txt");
    write_file(&file, b"watch content");
    set_mtime(&file, old_time(120));
    let started = Instant::now();
    let ingested = wait_until(Duration::from_secs(10), || {
        !file.exists() && env.view_path("main", "watched.txt").exists()
    });
    assert!(ingested, "watch did not ingest within timeout");
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "SNOWSTOR_POLL_INTERVAL_SECS=1 was not honored: {:?}",
        started.elapsed()
    );
    let kill = std::process::Command::new("kill")
        .arg("-INT")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    assert!(kill.success());
    let status = wait_child_timeout(&mut child, Duration::from_secs(10));
    assert!(status.success(), "watch must exit cleanly on SIGINT");
    let out = child.wait_with_output().unwrap();
    let stdout = stdout_of(&out);
    assert!(
        stdout.contains("source watch (tree main): files=1"),
        "stdout: {stdout}"
    );
    assert_eq!(
        fs::read(env.view_path("main", "watched.txt")).unwrap(),
        b"watch content"
    );
}

#[test]
fn ingest_all_processes_mirror_and_dropzone_sources_and_reports_each() {
    let env = Env::new();
    env.db.create_tree("m").unwrap();
    env.db.create_tree("d").unwrap();
    let mirror_src = env.source_dir("all-mirror");
    let drop_src = env.source_dir("all-drop");
    write_file(&mirror_src.join("keep.txt"), b"mirror all");
    set_mtime(&mirror_src.join("keep.txt"), old_time(120));
    write_file(&drop_src.join("take.txt"), b"drop all");
    set_mtime(&drop_src.join("take.txt"), old_time(120));
    let config = AppConfig {
        sources: vec![
            mirror("all-mirror", "m", &mirror_src, 0),
            dropzone("all-drop", "d", &drop_src, 0),
        ],
        ..AppConfig::default()
    };

    let report = ingest_all(&env.db, &env.store, &config).unwrap();
    assert_eq!(report.sources.len(), 2);
    assert_eq!(report.sources[0].source_id, "all-mirror");
    assert_eq!(report.sources[0].files_ingested, 1);
    assert_eq!(report.sources[0].sources_deleted, 0);
    assert!(mirror_src.join("keep.txt").is_file());
    assert_eq!(report.sources[1].source_id, "all-drop");
    assert_eq!(report.sources[1].files_ingested, 1);
    assert_eq!(report.sources[1].sources_deleted, 1);
    assert!(!drop_src.join("take.txt").exists());
    assert_eq!(
        fs::read(env.view_path("m", "keep.txt")).unwrap(),
        b"mirror all"
    );
    assert_eq!(
        fs::read(env.view_path("d", "take.txt")).unwrap(),
        b"drop all"
    );
}

fn age_dir(path: &Path) {
    fs::File::open(path)
        .unwrap()
        .set_times(fs::FileTimes::new().set_modified(old_time(3600)))
        .unwrap();
}

#[test]
fn dropzone_skips_unchanged_dir_with_ignored_file() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("drop");
    write_file(&src.join("sub/.DS_Store"), b"ignored");
    let source = dropzone("drop", "main", &src, 0);
    let first = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(first.empty_dirs_ingested, 1);
    assert!(first.materialized);
    let second = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(second.batches_committed, 0);
    assert_eq!(second.empty_dirs_ingested, 0);
    assert!(!second.materialized);
    assert!(src.join("sub/.DS_Store").exists());
}

#[test]
fn dropzone_cleanup_rechecks_dir_cooldown_after_unlink() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("drop");
    let dir = src.join("sub");
    let file = dir.join("old");
    write_file(&file, b"old");
    set_mtime(&file, old_time(3600));
    age_dir(&dir);
    let source = dropzone("drop", "main", &src, 600);
    let first = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(first.sources_deleted, 1);
    assert!(!file.exists());
    assert!(dir.is_dir());
    age_dir(&dir);
    ingest_source(&env.db, &env.store, &source).unwrap();
    assert!(!dir.exists());
}

// 通过 CLI 调用 ingest_all，便于同时核对 stderr 告警和数据库结果。
fn mirror_cmd(env: &Env, sources: &[(&str, &Path)]) -> std::process::Command {
    let config = env.root().join("sources.toml");
    let mut text = String::new();
    for (id, path) in sources {
        text.push_str(&format!(
            "[[sources]]\nid = \"{id}\"\nmode = \"mirror\"\ntree = \"{id}\"\npath = \"{}\"\n",
            path.display()
        ));
    }
    write_file(&config, text.as_bytes());
    let mut cmd = env.cmd();
    cmd.arg("--config").arg(config);
    cmd
}

#[test]
fn mirror_directory_replaced_by_file_keeps_history_and_ingests_other_sources() {
    let env = Env::new();
    env.db.create_tree("a").unwrap();
    env.db.create_tree("b").unwrap();
    let a = env.source_dir("a");
    let b = env.source_dir("b");
    write_file(&a.join("dir/old"), b"archive");
    ingest_source(&env.db, &env.store, &mirror("a", "a", &a, 0)).unwrap();
    let old = entity_id_at(&env, "a", "dir/old").unwrap();
    fs::remove_file(a.join("dir/old")).unwrap();
    fs::remove_dir(a.join("dir")).unwrap();
    write_file(&a.join("dir"), b"replacement");
    write_file(&a.join("healthy"), b"healthy");
    write_file(&b.join("next"), b"next");
    let out = mirror_cmd(&env, &[("a", &a), ("b", &b)])
        .arg("ingest")
        .output()
        .unwrap();
    assert_success(&out, "ingest");
    let warnings = stderr_of(&out);
    assert!(
        warnings.contains("[WARN] source a: invalid tree topology: non-directory \"dir\""),
        "{warnings}"
    );
    assert_eq!(entity_id_at(&env, "a", "dir/old"), Some(old));
    assert_eq!(fs::read(env.view_path("a", "dir/old")).unwrap(), b"archive");
    assert_eq!(fs::read(env.view_path("a", "healthy")).unwrap(), b"healthy");
    assert_eq!(fs::read(env.view_path("b", "next")).unwrap(), b"next");
}

#[test]
fn ingest_and_materialize_preserve_literal_backslashes() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("src");
    let paths = [r"a\b.txt", "a/b.txt", r"dir\name/child.txt", "plain.txt"];
    for path in paths {
        write_file(&src.join(path), path.as_bytes());
    }

    let source = mirror("src", "main", &src, 0);
    let report = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(report.batches_committed, 1);
    assert_eq!(report.files_ingested, paths.len());
    assert_eq!(report.files_skipped, 0);
    assert!(report.materialized);

    // 再次投影时要能原样识别已有的文件和目录。
    let report = materialize_tree(&env.db, &env.store, "main", false).unwrap();
    assert_eq!(report.unchanged, paths.len() + 2);
    for path in paths {
        assert!(entity_id_at(&env, "main", path).is_some(), "{path}");
        assert_eq!(
            fs::read(env.view_path("main", path)).unwrap(),
            path.as_bytes()
        );
    }
}

#[test]
fn ingest_warns_and_continues_after_source_permission_denied() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("src");
    let file = src.join("blocked-file");
    let dir = src.join("blocked-dir");
    write_file(&file, b"private");
    write_file(&dir.join("child"), b"nested");
    write_file(&src.join("good"), b"good");
    fs::set_permissions(&file, fs::Permissions::from_mode(0o000)).unwrap();
    // root 等特权用户仍可能读到 000 文件，无法触发权限错误。
    if fs::File::open(&file).is_ok() {
        return;
    }
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o000)).unwrap();
    let out = mirror_cmd(&env, &[("main", &src)])
        .arg("ingest")
        .output()
        .unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    let report = assert_success(&out, "ingest");
    assert!(report.contains("skipped=2"), "{report}");
    let warnings = stderr_of(&out);
    for name in ["blocked-file", "blocked-dir"] {
        assert!(
            warnings
                .lines()
                .any(|line| line.contains("[WARN]") && line.contains(name)),
            "{warnings}"
        );
        assert!(tree_entry(&env, "main", name).is_none());
    }
    assert_eq!(fs::read(env.view_path("main", "good")).unwrap(), b"good");

    // 恢复权限后下轮补齐，已入库的正常文件无需重读。
    let source = mirror("main", "main", &src, 0);
    let retry = ingest_source(&env.db, &env.store, &source).unwrap();
    assert_eq!(retry.files_ingested, 2);
    assert_eq!(retry.files_skipped, 1);
}

#[test]
fn ingest_skips_non_utf8_names_and_symlink_targets() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("src");
    let bad = OsStr::from_bytes(b"bad\xff");
    write_file(&src.join(bad), b"bad");
    env.make_symlink(&src.join("link"), Path::new(bad));
    write_file(&src.join("good"), b"good");
    let out = mirror_cmd(&env, &[("main", &src)])
        .arg("ingest")
        .output()
        .unwrap();
    let report = assert_success(&out, "ingest");
    assert!(report.contains("skipped=2"), "{report}");
    let warnings = stderr_of(&out);
    assert!(warnings.contains("[WARN] non-UTF-8 path"), "{warnings}");
    assert!(
        warnings.contains("[WARN] non-UTF-8 symlink target for link"),
        "{warnings}"
    );
    assert_eq!(fs::read(env.view_path("main", "good")).unwrap(), b"good");
    assert!(tree_entry(&env, "main", "link").is_none());
}

#[test]
fn watch_recovers_from_missing_source_and_exits_on_sigint() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.root().join("missing");
    let log = env.root().join("watch.log");
    let mut child = mirror_cmd(&env, &[("main", &src)])
        .arg("watch")
        .env("SNOWSTOR_POLL_INTERVAL_SECS", "1")
        .stderr(fs::File::create(&log).unwrap())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let warned = wait_until(Duration::from_secs(5), || {
        fs::read_to_string(&log)
            .unwrap()
            .contains("[WARN] watch round failed")
    });
    write_file(&src.join("recovered"), b"ok");
    let recovered = wait_until(Duration::from_secs(5), || {
        env.view_path("main", "recovered").is_file()
    });
    let signal = std::process::Command::new("kill")
        .arg("-INT")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    let status = wait_child_timeout(&mut child, Duration::from_secs(5));
    let log = fs::read_to_string(log).unwrap();
    assert!(warned && recovered, "{log}");
    assert!(signal.success() && status.success(), "{status}: {log}");
}
