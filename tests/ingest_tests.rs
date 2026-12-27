mod common;

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use common::*;
use snowstor::{
    ingest_source, ingest_source_with_before_unlink_hook, materialize_tree, EntityKind,
};

#[derive(Clone)]
struct Capture(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Capture {
    type Writer = Capture;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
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
    let report = ingest_source(&source, &env.db, &env.store, None).unwrap();
    assert_eq!(report.files_ingested, 1);
    assert_eq!(report.symlinks_ingested, 0);
    assert_eq!(report.skipped_cooldown, 1);
    assert_eq!(report.skipped_ignored, junk_names.len() + 1);
    assert_eq!(report.batches, 1);
    assert_eq!(report.syncfs_calls, 1);
    assert_eq!(report.transactions, 1);
    assert!(report.directories_ingested >= 2);
    assert!(!hello.exists(), "committed dropzone source must be deleted");
    assert!(fresh.exists(), "cooling source must be kept");
    for name in junk_names {
        assert!(src.join(name).exists(), "ignored file removed: {name}");
    }
    assert!(src.join("sub/.DS_Store").exists());
    assert!(
        !src.join("docs").exists(),
        "empty dirs cleaned after unlink"
    );

    let hash = hash_of(b"hello dropzone");
    let blob = env.store.resolve_path(&hash);
    assert_eq!(mode(&blob), 0o444);
    assert_eq!(fs::read(&blob).unwrap(), b"hello dropzone");
    let view = env.view_path("main", "docs/hello.txt");
    assert_eq!(ino_of(&view), ino_of(&blob));
    assert_eq!(fs::read(&view).unwrap(), b"hello dropzone");
    let entry = env
        .db
        .get_tree_entry("main", "docs/hello.txt")
        .unwrap()
        .unwrap();
    assert!(entry.entity_id.is_some());
    assert_eq!(env.db.list_ingest_clues().unwrap().len(), 1);
    assert!(env.db.list_ingest_clues().unwrap()[0]
        .orig_path
        .ends_with("hello.txt"));

    set_mtime(&fresh, old_time(120));
    let report = ingest_source(&source, &env.db, &env.store, None).unwrap();
    assert_eq!(report.files_ingested, 1);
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
    let mut seen_order = Vec::new();
    let report = ingest_source_with_before_unlink_hook(&source, &env.db, &env.store, |path| {
        // When batch 2 reaches unlink, batch 1's source must already have been unlinked.
        if path.file_name().and_then(|n| n.to_str()) == Some("f2.txt") {
            assert!(
                !src.join("f1.txt").exists(),
                "batch 1 dropzone source must be unlinked immediately after batch 1 commits"
            );
        }
        seen_order.push(path.file_name().unwrap().to_string_lossy().into_owned());
    })
    .unwrap();
    assert_eq!(report.files_ingested, 2);
    assert_eq!(report.batches, 2);
    assert_eq!(report.syncfs_calls, 2);
    assert_eq!(report.transactions, 2);
    assert_eq!(seen_order, vec!["f1.txt", "f2.txt"]);
    assert!(!src.join("f1.txt").exists() && !src.join("f2.txt").exists());

    let outside = env.root().join("outside-link-target");
    write_file(&outside, b"outside target content");
    let link = src.join("sym");
    env.make_symlink(&link, &outside);
    let report = ingest_source(&source, &env.db, &env.store, None).unwrap();
    assert_eq!(report.symlinks_ingested, 1);
    assert!(!is_symlink(&link) && !link.exists());
    assert_eq!(fs::read(&outside).unwrap(), b"outside target content");
    let entry = env.db.get_tree_entry("main", "sym").unwrap().unwrap();
    let entity = env
        .db
        .get_entity(entry.entity_id.as_deref().unwrap())
        .unwrap()
        .unwrap();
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
    let err = error_text(ingest_source(&missing, &env.db, &env.store, None));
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
    let report = ingest_source(&source, &env.db, &env.store, None).unwrap();
    assert_eq!(report.files_ingested, 2);
    assert_eq!(report.symlinks_ingested, 1);
    let after = fs::metadata(&a).unwrap();
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.modified().unwrap(), before.modified().unwrap());
    assert_eq!(mode(&a), 0o640);
    assert_eq!(fs::read(&a).unwrap(), b"mirror one");
    let hash1 = hash_of(b"mirror one");
    let blob1 = env.store.resolve_path(&hash1);
    assert_eq!(mode(&blob1), 0o444);
    assert_ne!(ino_of(&a), ino_of(&blob1));
    assert_eq!(fs::metadata(&a).unwrap().nlink(), 1);
    let state = env.db.get_mirror_state("m-src", "a.txt").unwrap().unwrap();
    assert_eq!(state.blob_hash, hash1);
    assert_eq!(state.size, 10);
    assert_eq!(ino_of(&env.view_path("m", "a.txt")), ino_of(&blob1));
    let first_entity = env
        .db
        .get_tree_entry("m", "a.txt")
        .unwrap()
        .unwrap()
        .entity_id
        .unwrap();

    // Sabotage views/m with a symlink to prove an idle 0-change mirror scan
    // skips materialize_tree completely instead of walking views/ every poll.
    let views_m = env.data_root().join("views/m");
    let views_backup = env.root().join("views-m-backup");
    fs::rename(&views_m, &views_backup).unwrap();
    env.make_symlink(&views_m, env.root());

    let report = ingest_source(&source, &env.db, &env.store, None).unwrap();
    assert_eq!(report.files_ingested, 0);
    assert_eq!(report.skipped_unchanged, 2);
    assert!(report.skipped_unchanged_entries >= 2);
    assert_eq!(fs::read(&a).unwrap(), b"mirror one");
    assert_eq!(mode(&a), 0o640);

    fs::remove_file(&views_m).unwrap();
    fs::rename(&views_backup, &views_m).unwrap();

    write_file(&a, b"mirror two updated");
    set_mtime(&a, old_time(100));
    let report = ingest_source(&source, &env.db, &env.store, None).unwrap();
    assert_eq!(report.files_ingested, 1);
    assert_eq!(report.skipped_unchanged, 1);
    assert_eq!(fs::read(&a).unwrap(), b"mirror two updated");
    assert_eq!(mode(&a), 0o640);
    assert_eq!(fs::metadata(&a).unwrap().nlink(), 1);
    let second_entity = env
        .db
        .get_tree_entry("m", "a.txt")
        .unwrap()
        .unwrap()
        .entity_id
        .unwrap();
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
        ino_of(&env.store.resolve_path(&hash2))
    );
}

#[test]
fn dropzone_toctou_hook_preserves_changed_replaced_and_removed_sources() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("toctou");
    let modified = src.join("modified.txt");
    let replaced = src.join("replaced.txt");
    let removed = src.join("removed.txt");
    write_file(&modified, b"orig-modified");
    write_file(&replaced, b"orig-replaced");
    write_file(&removed, b"orig-removed");
    for path in [&modified, &replaced, &removed] {
        set_mtime(path, old_time(120));
    }
    let capture = Capture(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(capture.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let mut calls = 0usize;
    let source = dropzone("toctou", "main", &src, 0);
    let report = ingest_source_with_before_unlink_hook(
        &source,
        &env.db,
        &env.store,
        |path: &std::path::Path| {
            calls += 1;
            match path.file_name().and_then(|n| n.to_str()) {
                Some("modified.txt") => {
                    fs::write(path, b"new-modified-content-longer").unwrap();
                    set_mtime(path, old_time(5));
                }
                Some("replaced.txt") => {
                    let temp = path.with_extension("replacement");
                    write_file(&temp, b"new-replaced-content");
                    fs::rename(&temp, path).unwrap();
                }
                Some("removed.txt") => fs::remove_file(path).unwrap(),
                other => panic!("unexpected hook path: {other:?}"),
            }
        },
    )
    .unwrap();
    assert_eq!(report.files_ingested, 3);
    assert_eq!(calls, 3);
    let logs = String::from_utf8_lossy(&capture.0.lock().unwrap()).into_owned();
    assert!(
        logs.contains("source changed; refusing to delete"),
        "logs: {logs}"
    );
    assert!(
        logs.contains("source disappeared before unlink"),
        "logs: {logs}"
    );
    assert_eq!(fs::read(&modified).unwrap(), b"new-modified-content-longer");
    assert_eq!(fs::read(&replaced).unwrap(), b"new-replaced-content");
    assert!(!removed.exists());
    let leftover_temps: Vec<_> = fs::read_dir(&src)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(".snowstor-"))
        .collect();
    assert!(
        leftover_temps.is_empty(),
        "dropzone must never leave quarantine/temp files behind: {leftover_temps:?}"
    );
    assert_eq!(
        fs::read(env.view_path("main", "modified.txt")).unwrap(),
        b"orig-modified"
    );
    assert_eq!(
        fs::read(env.view_path("main", "replaced.txt")).unwrap(),
        b"orig-replaced"
    );

    let report = ingest_source(&source, &env.db, &env.store, None).unwrap();
    assert_eq!(report.files_ingested, 2);
    assert!(!modified.exists() && !replaced.exists());
    assert_eq!(
        fs::read(env.view_path("main", "modified.txt")).unwrap(),
        b"new-modified-content-longer"
    );
    assert_eq!(
        fs::read(env.view_path("main", "replaced.txt")).unwrap(),
        b"new-replaced-content"
    );
}

#[test]
fn dropzone_toctou_refuses_unlink_through_replaced_parent_symlink() {
    let env = Env::new();
    env.db.create_tree("main").unwrap();
    let src = env.source_dir("toctou-parent");
    let file = src.join("nested/keep.txt");
    write_file(&file, b"parent-symlink-content");
    set_mtime(&file, old_time(120));
    let outside = env.root().join("outside-parent");
    write_file(&outside.join("sentinel.txt"), b"outside sentinel");
    let victim = outside.join("keep.txt");
    let nested = src.join("nested");
    let moved = src.join("nested-moved");
    let mut calls = 0usize;
    let source = dropzone("parent", "main", &src, 0);
    let report = ingest_source_with_before_unlink_hook(
        &source,
        &env.db,
        &env.store,
        |path: &std::path::Path| {
            calls += 1;
            assert_eq!(path, file);
            fs::hard_link(path, &victim).unwrap();
            fs::rename(&nested, &moved).unwrap();
            env.make_symlink(&nested, &outside);
        },
    )
    .unwrap();
    assert_eq!(report.files_ingested, 1);
    assert_eq!(calls, 1);
    assert_eq!(fs::read(&victim).unwrap(), b"parent-symlink-content");
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside sentinel"
    );
    assert!(is_symlink(&nested));
    assert_eq!(
        fs::read(moved.join("keep.txt")).unwrap(),
        b"parent-symlink-content"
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
    let err = error_text(ingest_source(&source, &env.db, &env.store, None));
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
    assert!(env
        .db
        .get_tree_entry("main", "nested/keep.txt")
        .unwrap()
        .is_some());
    let blob_path = env
        .store
        .resolve_path(&hash_of(b"materialize-failure-content"));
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
    let outside = env.root().join("outside-cleanup");
    write_file(&outside.join("sentinel.txt"), b"outside sentinel");
    env.make_symlink(&src.join("linkdir"), &outside);
    // Fresh symlink is still inside cooldown, so it survives the unlink phase
    // and exercises empty-directory cleanup without following symlinks.
    let source = dropzone("cleanup", "main", &src, 10);
    let report = ingest_source(&source, &env.db, &env.store, None).unwrap();
    assert_eq!(report.files_ingested, 1);
    assert!(!src.join("nested").exists());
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
    let mut child = Command::new(env!("CARGO_BIN_EXE_snow"))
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
    let kill = Command::new("kill")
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
