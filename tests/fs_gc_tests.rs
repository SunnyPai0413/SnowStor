mod common;

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

use common::*;
use snowstor::{
    ensure_same_fs, ingest_source, run_blob_gc, validate_tree_name, validate_virtual_path,
    BlobHash, BlobStore, GcOptions, IngestMethod, LocalIngestOptions,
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
    assert_eq!(store.resolve_path(&hash), expected);

    store.put_reader(&hash, &content[..]).unwrap();
    assert!(staging_empty(&store));
    assert!(expected.is_file());
    assert_eq!(mode(&expected), 0o444);
    assert_eq!(fs::read(&expected).unwrap(), content);
    store.sync_filesystem().unwrap();

    let first = fs::metadata(&expected).unwrap();
    let first_ino = first.ino();
    let first_mtime = first.modified().unwrap();
    store.put_reader(&hash, &content[..]).unwrap();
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
    assert!(!store.resolve_path(&wrong).exists());
    assert!(staging_empty(&store));
    assert_eq!(fs::read(&expected).unwrap(), content);

    // A non-regular target must be rejected instead of replaced.
    let dir_content = b"target is a directory";
    let dir_hash = hash_of(dir_content);
    let dir_target = store.resolve_path(&dir_hash);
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
    assert!(!store.resolve_path(&blake).exists());
    assert!(staging_empty(&store));

    let src = store.data_root().parent().unwrap().join("blake-source");
    write_file(&src, b"x");
    assert_err_contains(
        store.ingest_local_file(&blake, &src, LocalIngestOptions::default()),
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
                disable_reflink: true,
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

        let method = store.ingest_local_file(&hash, &source, options).unwrap();
        if expect_copy {
            assert_eq!(method, IngestMethod::Copy, "{label}: forced copy");
        } else {
            assert!(
                matches!(method, IngestMethod::Reflink | IngestMethod::Copy),
                "{label}: unexpected method {method:?}"
            );
        }
        let blob = store.resolve_path(&hash);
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
        let again = store.ingest_local_file(&hash, &source, options).unwrap();
        assert_eq!(again, IngestMethod::Deduplicated, "{label}: dedup");
        assert_eq!(fs::metadata(&blob).unwrap().ino(), blob_ino);
        assert_eq!(mode(&source), 0o640);
        assert_eq!(fs::metadata(&source).unwrap().nlink(), 1);

        // Wrong hash cleans staging and leaves the source untouched.
        let wrong = hash_of(b"not the source content");
        assert_err_contains(
            store.ingest_local_file(&wrong, &source, options),
            "integrity mismatch",
        );
        assert!(!store.resolve_path(&wrong).exists());
        assert!(staging_empty(&store));
        assert_eq!(fs::read(&source).unwrap(), content.as_bytes());
        assert_eq!(mode(&source), 0o640);

        // Non-regular source is rejected.
        let dir_source = tmp.path().join("source-dir");
        fs::create_dir_all(&dir_source).unwrap();
        assert_err_contains(
            store.ingest_local_file(&hash, &dir_source, options),
            "not a regular file",
        );
    }
}

#[test]
fn virtual_path_tree_name_and_exdev_guards() {
    for good in ["a", "a/b.txt", "dir.with.dots/file-1", "x/y/z"] {
        validate_virtual_path(good).unwrap();
    }
    for bad in [
        "", "/abs", "a/", "a//b", ".", "..", "../a", "a/../b", "a\\b", "a\0b",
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
    ensure_same_fs(7, 7).unwrap();
    // Same helper `ensure_views_root` calls at projection time; cross-fs mounts
    // cannot be created unprivileged here, so the mapping itself is asserted.
    assert_err_contains(ensure_same_fs(7, 8), "EXDEV");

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
    let active_path = store.resolve_path(&active);
    let young_path = store.resolve_path(&young);
    let old_path = store.resolve_path(&old);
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

    let options = GcOptions {
        file_grace_secs: 3600,
        staging_grace_secs: 3600,
        dry_run: true,
    };
    let dry = run_blob_gc(&store, [active.as_str()], options.clone()).unwrap();
    assert!(dry.dry_run);
    assert_eq!(dry.active_blobs, 1);
    assert!(dry.deleted.is_empty());
    assert_eq!(dry.would_delete.len(), 2);
    assert!(dry.would_delete.contains(&blob_rel(&old)));
    assert!(dry
        .would_delete
        .contains(&"staging/staging-old.tmp".to_string()));
    assert!(dry.protected.contains(&blob_rel(&young)));
    assert!(dry
        .protected
        .contains(&"staging/staging-young.tmp".to_string()));
    assert!(dry.skipped.contains(&blob_rel(&active)));
    assert!(dry.skipped.contains(&"blobs/README.txt".to_string()));
    assert!(dry.skipped.contains(&"blobs/zz".to_string()));
    assert!(dry.skipped.contains(&"blobs/aa/bb/not-a-blob".to_string()));
    assert!(dry.skipped.contains(&"staging/sub".to_string()));
    for list in [&dry.would_delete, &dry.protected, &dry.skipped] {
        assert!(
            list.windows(2).all(|w| w[0] <= w[1]),
            "list not sorted: {list:?}"
        );
    }
    assert!(old_path.is_file() && staging_old.is_file());
    let dry_again = run_blob_gc(&store, [active.as_str()], options).unwrap();
    assert_eq!(dry_again, dry, "dry-run report must be deterministic");

    let real = run_blob_gc(
        &store,
        [active.as_str()],
        GcOptions {
            file_grace_secs: 3600,
            staging_grace_secs: 3600,
            dry_run: false,
        },
    )
    .unwrap();
    assert!(!real.dry_run);
    assert_eq!(real.deleted, dry.would_delete);
    assert_eq!(real.protected, dry.protected);
    assert_eq!(real.skipped, dry.skipped);
    assert!(!old_path.exists());
    assert!(!staging_old.exists());
    assert!(active_path.exists() && young_path.exists());
    assert!(staging_young.exists() && staging_subdir.is_dir());
    assert!(unexpected.exists() && bad_shard.is_dir() && wrong_name.exists());
}

#[test]
fn gc_defaults_and_independent_graces() {
    let defaults = GcOptions::default();
    assert_eq!(defaults.file_grace_secs, 7 * 24 * 60 * 60);
    assert_eq!(defaults.staging_grace_secs, 7 * 24 * 60 * 60);
    assert!(!defaults.dry_run);

    let (_tmp, store) = fresh_store();
    let blob1 = put_blob(&store, b"long blob grace");
    let blob1_path = store.resolve_path(&blob1);
    set_mtime(&blob1_path, old_time(200));
    let staging1 = store.staging_root().join("short-staging-grace.tmp");
    write_file(&staging1, b"short staging");
    set_mtime(&staging1, old_time(200));
    let report = run_blob_gc(
        &store,
        Vec::<String>::new(),
        GcOptions {
            file_grace_secs: 1000,
            staging_grace_secs: 60,
            dry_run: false,
        },
    )
    .unwrap();
    assert!(report.protected.contains(&blob_rel(&blob1)));
    assert!(report
        .deleted
        .contains(&"staging/short-staging-grace.tmp".to_string()));
    assert!(blob1_path.is_file() && !staging1.exists());

    let blob2 = put_blob(&store, b"short blob grace");
    let blob2_path = store.resolve_path(&blob2);
    set_mtime(&blob2_path, old_time(200));
    let staging2 = store.staging_root().join("long-staging-grace.tmp");
    write_file(&staging2, b"long staging");
    set_mtime(&staging2, old_time(200));
    let report = run_blob_gc(
        &store,
        Vec::<String>::new(),
        GcOptions {
            file_grace_secs: 60,
            staging_grace_secs: 1000,
            dry_run: false,
        },
    )
    .unwrap();
    assert!(report.deleted.contains(&blob_rel(&blob2)));
    assert!(report
        .protected
        .contains(&"staging/long-staging-grace.tmp".to_string()));
    assert!(!blob2_path.exists() && staging2.is_file());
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
    let protected = env.ok(&[
        "gc",
        "--prune-orphans",
        "--orphan-grace-secs",
        "3600",
        "--grace-secs",
        "3600",
        "--staging-grace-secs",
        "3600",
    ]);
    assert!(
        protected.contains("orphans: total=1 eligible=0 pruned=0"),
        "stdout: {protected}"
    );
    assert!(env.db.get_entity(&stale_id).unwrap().is_some());
    sql_exec(
        env.sqlite_path(),
        &format!(
            "UPDATE entities SET updated_at = '1970-01-01T00:00:00Z' WHERE id = '{stale_id}';"
        ),
    );
    let old_staging = env.data_root().join("staging/old.tmp");
    write_file(&old_staging, b"old staging");
    set_mtime(&old_staging, old_time(120));

    let out = env.ok(&[
        "gc",
        "--prune-orphans",
        "--orphan-grace-secs",
        "60",
        "--grace-secs",
        "60",
        "--staging-grace-secs",
        "60",
    ]);
    let mat_pos = out.find("materialize dry_run=false").unwrap();
    let gc_pos = out.find("gc dry_run=false").unwrap();
    assert!(mat_pos < gc_pos, "materialize must run before gc: {out}");
    assert!(
        out.contains("materialize dry_run=false linked=0 unchanged=1 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"),
        "stdout: {out}"
    );
    assert!(out.contains("pruned=1"), "stdout: {out}");
    assert!(
        out.contains(&format!("deleted: {}", blob_rel(&stale_hash))),
        "stdout: {out}"
    );
    assert!(out.contains("deleted: staging/old.tmp"), "stdout: {out}");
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
    let doomed_path = env.store.resolve_path(&doomed);
    set_mtime(&doomed_path, old_time(120));
    let young_staging = env.data_root().join("staging/young.tmp");
    write_file(&young_staging, b"young staging");
    let dry = env.ok(&[
        "gc",
        "--dry-run",
        "--grace-secs",
        "60",
        "--staging-grace-secs",
        "60",
    ]);
    assert!(
        dry.contains("materialize dry_run=true linked=1 unchanged=1 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"),
        "stdout: {dry}"
    );
    assert!(dry.contains("gc dry_run=true"), "stdout: {dry}");
    assert!(
        dry.contains(&format!("would_delete: {}", blob_rel(&doomed))),
        "stdout: {dry}"
    );
    assert!(!env.view_path("main", "pending.txt").exists());
    assert!(doomed_path.exists());
    assert!(young_staging.exists());

    // Projection failure aborts GC before deleting blobs/entities or staging.
    env.db.create_tree("broken").unwrap();
    let outside = env.root().join("outside-views");
    write_file(&outside.join("sentinel.txt"), b"outside sentinel");
    let views = env.data_root().join("views");
    env.make_symlink(&views.join("broken"), &outside);
    let err = env.fail(&["gc", "--grace-secs", "0", "--staging-grace-secs", "0"]);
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

    let skipped = env.ok(&["gc", "--gc-enabled", "false"]);
    assert!(skipped.contains("gc skipped:"), "stdout: {skipped}");
    assert!(doomed_path.is_file());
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
    let first = ingest_source(&cfg, &env.db, &env.store, None).unwrap();
    assert_eq!(first.files_ingested, 1);
    let hash = hash_of(b"mirror gc content");
    let blob_path = env.store.resolve_path(&hash);
    assert!(env
        .db
        .get_mirror_state("m-gc", "photo.bin")
        .unwrap()
        .is_some());

    // Remove from tree, expire grace, and run full CLI gc --prune-orphans.
    env.db.remove_tree_entry("mirror", "photo.bin").unwrap();
    sql_exec(
        env.sqlite_path(),
        "UPDATE entities SET updated_at = '2020-01-01T00:00:00Z';",
    );
    set_mtime(&blob_path, old_time(300));
    let out = env.ok(&[
        "gc",
        "--prune-orphans",
        "--orphan-grace-secs",
        "60",
        "--grace-secs",
        "60",
        "--staging-grace-secs",
        "60",
    ]);
    assert!(out.contains("pruned=1"), "stdout: {out}");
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
    let reingest = ingest_source(&cfg, &env.db, &env.store, None).unwrap();
    assert_eq!(reingest.files_ingested, 1);
    assert!(blob_path.is_file());
    assert_eq!(
        fs::read(env.view_path("mirror", "photo.bin")).unwrap(),
        b"mirror gc content"
    );
}

#[test]
fn cli_config_precedence_env_toml_defaults_and_vec_warning() {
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
    let clean = |args: &[&str], cwd: &Path| -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_snow"));
        c.current_dir(cwd).args(args);
        for key in [
            "SNOWSTOR_CONFIG",
            "SNOWSTOR_DATA_ROOT",
            "SNOWSTOR_SQLITE_PATH",
            "SNOWSTOR_SQLITE_VEC_PATH",
            "SNOWSTOR_GC_ENABLED",
            "SNOWSTOR_ORPHAN_GRACE_SECS",
            "SNOWSTOR_STAGING_GRACE_SECS",
            "SNOWSTOR_POLL_INTERVAL_SECS",
            "SNOWSTOR_HTTP_BIND",
        ] {
            c.env_remove(key);
        }
        c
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
    let mut c = clean(
        &[
            "--config",
            toml_cfg.to_str().unwrap(),
            "--data-root",
            cli_root.to_str().unwrap(),
            "--sqlite-path",
            cli_sqlite.to_str().unwrap(),
            "migrate",
        ],
        root,
    );
    c.env("SNOWSTOR_CONFIG", &other_cfg)
        .env("SNOWSTOR_DATA_ROOT", &env_root)
        .env("SNOWSTOR_SQLITE_PATH", env_root.join("env.sqlite"))
        .env("SNOWSTOR_HTTP_BIND", "127.0.0.1:9999");
    assert_success(&c.output().unwrap(), "config cli precedence");
    assert!(cli_sqlite.is_file());
    assert!(!env_root.exists() && !toml_root.exists() && !other_root.exists());

    let mut c = clean(&["--config", toml_cfg.to_str().unwrap(), "migrate"], root);
    c.env("SNOWSTOR_CONFIG", &other_cfg);
    assert_success(&c.output().unwrap(), "config explicit over env config");
    assert!(toml_sqlite.is_file() && !other_root.exists());

    let mut c = clean(&["migrate"], root);
    c.env("SNOWSTOR_CONFIG", &env_cfg)
        .env("SNOWSTOR_DATA_ROOT", &env_root);
    assert_success(&c.output().unwrap(), "env over config");
    assert!(env_root.join("snowstor.sqlite").is_file());
    assert!(!env_cfg_root.exists());

    let mut c = clean(&["migrate"], root);
    c.env("SNOWSTOR_SQLITE_PATH", root.join("env.sqlite"));
    assert_success(&c.output().unwrap(), "env sqlite path");
    assert!(root.join("env.sqlite").is_file());

    assert_success(
        &clean(&["migrate"], root).output().unwrap(),
        "config default",
    );
    assert!(root.join("snowstor-data/snowstor.sqlite").is_file());

    let mut c = clean(
        &[
            "--sqlite-vec-path",
            root.join("missing.so").to_str().unwrap(),
            "migrate",
        ],
        root,
    );
    let out = c.output().unwrap();
    let stdout = assert_success(&out, "migrate invalid sqlite-vec path");
    assert!(stdout.contains("schema_version: 1"));
    let warning = stderr_of(&out);
    assert!(
        warning.contains("warning:") && warning.contains("sqlite-vec"),
        "stderr: {warning}"
    );
}
