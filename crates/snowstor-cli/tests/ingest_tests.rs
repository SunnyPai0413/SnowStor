//! Integration tests for the local dropzone/mirror ingester and `snow watch`.

use std::ffi::CString;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use snowstor_cli::ingest::ingest_source;
use snowstor_core::{
    AppConfig, BlobHash, EntityKind, SourceConfig, SourceMode, DEFAULT_BATCH_MAX_BYTES,
    DEFAULT_BATCH_MAX_FILES, DEFAULT_COOLDOWN_SECS,
};
use snowstor_sidecar::SidecarDb;
use snowstor_storage::LocalFsBlobStore;
use tempfile::TempDir;

fn snow_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_snow"));
    for name in [
        "SNOWSTOR_CONFIG",
        "SNOWSTOR_DATA_ROOT",
        "SNOWSTOR_SQLITE_PATH",
        "SNOWSTOR_HTTP_BIND",
        "SNOWSTOR_ORPHAN_GRACE_SECS",
        "SNOWSTOR_STAGING_GRACE_SECS",
        "SNOWSTOR_GC_ENABLED",
        "SNOWSTOR_POLL_INTERVAL_SECS",
        "SNOWSTOR_SQLITE_VEC_PATH",
    ] {
        command.env_remove(name);
    }
    command
}

fn set_mtime(path: &Path, when: SystemTime) {
    let duration = when
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_secs(0));
    let secs = duration.as_secs() as libc::time_t;
    let nsecs = duration.subsec_nanos() as i64;
    let times = [
        libc::timespec {
            tv_sec: secs,
            tv_nsec: nsecs,
        },
        libc::timespec {
            tv_sec: secs,
            tv_nsec: nsecs,
        },
    ];
    let c_path = CString::new(path.as_os_str().as_bytes()).unwrap();
    let rc = unsafe {
        libc::utimensat(
            libc::AT_FDCWD,
            c_path.as_ptr(),
            times.as_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    assert_eq!(rc, 0, "utimensat failed for {}", path.display());
}

fn old_time(seconds_ago: u64) -> SystemTime {
    SystemTime::now() - Duration::from_secs(seconds_ago)
}

fn write_file(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, bytes).unwrap();
}

struct TestEnv {
    _dir: TempDir,
    source_dir: PathBuf,
    db: SidecarDb,
    store: LocalFsBlobStore,
}

impl TestEnv {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let data_root = dir.path().join("data");
        let source_dir = dir.path().join("source");
        fs::create_dir_all(&source_dir).unwrap();
        let db = SidecarDb::open(data_root.join("snowstor.sqlite")).unwrap();
        db.create_tree("main").unwrap();
        let store = LocalFsBlobStore::new(&data_root).unwrap();
        Self {
            _dir: dir,
            source_dir,
            db,
            store,
        }
    }

    fn source(&self, mode: SourceMode, cooldown_secs: u64) -> SourceConfig {
        SourceConfig {
            id: match mode {
                SourceMode::Dropzone => "drop".to_string(),
                SourceMode::Mirror => "mirror".to_string(),
            },
            mode,
            tree: "main".to_string(),
            path: self.source_dir.clone(),
            source_host: "testhost".to_string(),
            cooldown_secs,
            batch_max_files: DEFAULT_BATCH_MAX_FILES,
            batch_max_bytes: DEFAULT_BATCH_MAX_BYTES,
        }
    }
}

fn tree_paths(db: &SidecarDb, tree: &str) -> Vec<String> {
    db.list_tree_entries(tree)
        .unwrap()
        .into_iter()
        .map(|entry| entry.virtual_path)
        .collect()
}

#[tokio::test]
async fn dropzone_respects_cooldown_and_deletes_source_after_commit() {
    let env = TestEnv::new();
    let stable = env.source_dir.join("stable.txt");
    let fresh = env.source_dir.join("fresh.txt");
    write_file(&stable, b"stable-content");
    write_file(&fresh, b"fresh-content");
    set_mtime(&stable, old_time(120));

    let source = env.source(SourceMode::Dropzone, 10);
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 1);
    assert_eq!(report.skipped_cooldown, 1);
    assert!(!stable.exists(), "stable dropzone file must be deleted");
    assert!(fresh.exists(), "cooling-down file must be preserved");
    assert_eq!(tree_paths(&env.db, "main"), vec!["stable.txt".to_string()]);

    // Once the file becomes stable it is ingested and deleted.
    set_mtime(&fresh, old_time(120));
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 1);
    assert_eq!(report.skipped_cooldown, 0);
    assert!(!fresh.exists());
    assert_eq!(
        tree_paths(&env.db, "main"),
        vec!["fresh.txt".to_string(), "stable.txt".to_string()]
    );
    assert_eq!(env.db.list_ingest_clues().unwrap().len(), 2);
}

#[tokio::test]
async fn dropzone_cleans_empty_subdirectories_and_deduplicates_blobs() {
    let env = TestEnv::new();
    let file_a = env.source_dir.join("sub/deep/a.txt");
    let file_b = env.source_dir.join("sub/deep/b.txt");
    let empty_dir = env.source_dir.join("lone-empty");
    write_file(&file_a, b"same-content");
    write_file(&file_b, b"same-content");
    set_mtime(&file_a, old_time(120));
    set_mtime(&file_b, old_time(120));
    fs::create_dir_all(&empty_dir).unwrap();

    let source = env.source(SourceMode::Dropzone, 0);
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 2);
    assert_eq!(report.directories_ingested, 3);
    assert_eq!(report.batches, 1);
    assert_eq!(report.syncfs_calls, 1);
    assert_eq!(report.transactions, 1);

    // Both files deduplicated into one blob row and one physical blob.
    let blobs = env.db.list_blobs().unwrap();
    assert_eq!(blobs.len(), 1);
    let entities = env.db.list_entities().unwrap();
    let file_entities: Vec<_> = entities
        .iter()
        .filter(|entity| entity.kind == EntityKind::File)
        .collect();
    assert_eq!(file_entities.len(), 2);
    assert!(file_entities
        .iter()
        .all(|entity| entity.blob_hash.as_ref() == Some(&blobs[0].hash)));
    assert_eq!(env.db.list_ingest_clues().unwrap().len(), 2);

    // Source files and the now-empty subdirectories are cleaned up.
    assert!(!file_a.exists());
    assert!(!file_b.exists());
    assert!(!env.source_dir.join("sub").exists());
    assert!(!empty_dir.exists());
    assert_eq!(fs::read_dir(&env.source_dir).unwrap().count(), 0);
    assert!(tree_paths(&env.db, "main").contains(&"lone-empty".to_string()));
    assert!(tree_paths(&env.db, "main").contains(&"sub/deep/a.txt".to_string()));
}

#[tokio::test]
async fn dropzone_symlink_deletes_link_but_not_target() {
    let env = TestEnv::new();
    let outside_dir = env._dir.path().join("outside");
    fs::create_dir_all(&outside_dir).unwrap();
    let target = outside_dir.join("target.txt");
    write_file(&target, b"outside-secret");
    let link = env.source_dir.join("link.txt");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    set_mtime(&link, old_time(120));

    let source = env.source(SourceMode::Dropzone, 0);
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.symlinks_ingested, 1);
    assert_eq!(report.files_ingested, 0);
    assert!(!link.exists(), "dropzone symlink itself must be removed");
    assert!(target.exists(), "symlink target must not be touched");
    assert_eq!(fs::read(&target).unwrap(), b"outside-secret");
    assert_eq!(env.db.list_blobs().unwrap().len(), 0);
    let entries = env.db.list_tree_entries("main").unwrap();
    let entry = entries
        .iter()
        .find(|entry| entry.virtual_path == "link.txt")
        .unwrap();
    let entity = env
        .db
        .get_entity(entry.entity_id.as_deref().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(entity.kind, EntityKind::Symlink);
    assert_eq!(
        entity.meta.symlink_target.as_deref(),
        Some(target.to_str().unwrap())
    );
}

#[tokio::test]
async fn missing_tree_failure_preserves_sources() {
    let env = TestEnv::new();
    let file = env.source_dir.join("keep.txt");
    write_file(&file, b"must-survive");
    set_mtime(&file, old_time(120));

    let mut source = env.source(SourceMode::Dropzone, 0);
    source.tree = "does-not-exist".to_string();
    let err = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("does not exist"),
        "unexpected error: {err:#}"
    );
    assert!(file.exists(), "failed ingest must never delete source files");
    assert_eq!(fs::read(&file).unwrap(), b"must-survive");
    assert!(env.db.list_blobs().unwrap().is_empty());
}

#[tokio::test]
async fn dropzone_commit_failure_preserves_sources() {
    let env = TestEnv::new();
    let file = env.source_dir.join("precious.txt");
    write_file(&file, b"precious-content");
    set_mtime(&file, old_time(120));

    // Force the SQLite batch transaction to fail after the blob has already
    // been staged into blobs/ so the failure path is exercised end-to-end.
    env.db
        .with_raw_connection(|conn| {
            conn.execute_batch(
                "CREATE TRIGGER fail_tree_entries
                 BEFORE INSERT ON tree_entries
                 BEGIN
                     SELECT RAISE(ABORT, 'forced failure');
                 END;",
            )
        })
        .unwrap();

    let source = env.source(SourceMode::Dropzone, 0);
    let err = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap_err();
    assert!(
        format!("{err:#}").contains("forced failure"),
        "unexpected error: {err:#}"
    );
    assert!(file.exists(), "failed SQLite commit must preserve source files");
    assert_eq!(fs::read(&file).unwrap(), b"precious-content");
    assert!(env.db.list_tree_entries("main").unwrap().is_empty());
    assert!(env.db.list_entities().unwrap().is_empty());
}

#[tokio::test]
async fn mirror_skips_unchanged_files_and_never_modifies_source() {
    let env = TestEnv::new();
    let file = env.source_dir.join("photo.bin");
    write_file(&file, b"mirror-content-v1");
    set_mtime(&file, old_time(120));
    fs::set_permissions(&file, fs::Permissions::from_mode(0o640)).unwrap();
    let before = fs::symlink_metadata(&file).unwrap();
    let before_content = fs::read(&file).unwrap();

    let source = env.source(SourceMode::Mirror, 0);
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 1);

    let after = fs::symlink_metadata(&file).unwrap();
    assert_eq!(after.permissions().mode() & 0o7777, 0o640);
    assert_eq!(after.modified().unwrap(), before.modified().unwrap());
    assert_eq!(after.ino(), before.ino());
    assert_eq!(fs::read(&file).unwrap(), before_content);

    let state = env
        .db
        .get_mirror_state("mirror", "photo.bin")
        .unwrap()
        .expect("mirror_state row");
    let expected_hash = BlobHash::sha256_from_bytes(b"mirror-content-v1");
    assert_eq!(state.blob_hash, expected_hash);
    assert_eq!(state.size, b"mirror-content-v1".len() as u64);

    let entries = env.db.list_tree_entries("main").unwrap();
    let entity_id = entries
        .iter()
        .find(|entry| entry.virtual_path == "photo.bin")
        .unwrap()
        .entity_id
        .clone()
        .unwrap();
    assert_eq!(env.db.list_entity_versions(&entity_id).unwrap().len(), 1);

    // Second scan skips the unchanged file and does not append a version.
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 0);
    assert_eq!(report.skipped_unchanged, 1);
    assert_eq!(env.db.list_entity_versions(&entity_id).unwrap().len(), 1);
    let after_second = fs::symlink_metadata(&file).unwrap();
    assert_eq!(after_second.permissions().mode() & 0o7777, 0o640);
    assert_eq!(after_second.modified().unwrap(), before.modified().unwrap());
    assert_eq!(fs::read(&file).unwrap(), before_content);

    // A changed file is ingested and appends a version, still without touching source.
    write_file(&file, b"mirror-content-v2-changed");
    set_mtime(&file, old_time(60));
    fs::set_permissions(&file, fs::Permissions::from_mode(0o640)).unwrap();
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 1);
    assert_eq!(env.db.list_entity_versions(&entity_id).unwrap().len(), 2);
    let after_change = fs::symlink_metadata(&file).unwrap();
    assert_eq!(after_change.permissions().mode() & 0o7777, 0o640);
    assert_eq!(fs::read(&file).unwrap(), b"mirror-content-v2-changed");
}

#[tokio::test]
async fn ignore_rules_skip_syncthing_and_os_junk() {
    let env = TestEnv::new();
    write_file(&env.source_dir.join("keep.txt"), b"keep-me");
    set_mtime(&env.source_dir.join("keep.txt"), old_time(120));
    for junk in [
        ".syncthing.tmp",
        "~syncthing~x.part",
        ".stignore",
        ".DS_Store",
        "._resource",
        "Thumbs.db",
        "thumbs.db",
    ] {
        let path = env.source_dir.join(junk);
        write_file(&path, b"junk");
        set_mtime(&path, old_time(120));
    }
    let stfolder = env.source_dir.join(".stfolder");
    let stversions = env.source_dir.join(".stversions");
    write_file(&stfolder.join("marker"), b"st");
    write_file(&stversions.join("old.bin"), b"old");

    let source = env.source(SourceMode::Dropzone, 0);
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 1);
    assert!(report.skipped_ignored >= 9);
    assert_eq!(tree_paths(&env.db, "main"), vec!["keep.txt".to_string()]);
    assert_eq!(env.db.list_entities().unwrap().len(), 1);

    // Ignored files are not dropzone payload and remain untouched.
    assert!(env.source_dir.join(".syncthing.tmp").exists());
    assert!(env.source_dir.join("~syncthing~x.part").exists());
    assert!(stfolder.exists());
    assert!(stversions.exists());
}

#[tokio::test]
async fn default_source_limits_match_specification() {
    let dir = tempfile::tempdir().unwrap();
    let source_dir = dir.path().join("drop");
    fs::create_dir_all(&source_dir).unwrap();
    let config_path = dir.path().join("snowstor.toml");
    let contents = format!(
        r#"
[[sources]]
id = "s1"
tree = "main"
path = "{}"
"#,
        source_dir.display()
    );
    fs::write(&config_path, contents).unwrap();
    let config = AppConfig::load(Some(&config_path)).unwrap();
    assert_eq!(config.sources.len(), 1);
    assert_eq!(config.sources[0].batch_max_files, 500);
    assert_eq!(config.sources[0].batch_max_bytes, 128 * 1024 * 1024);
    assert_eq!(config.sources[0].batch_max_files, DEFAULT_BATCH_MAX_FILES);
    assert_eq!(config.sources[0].batch_max_bytes, DEFAULT_BATCH_MAX_BYTES);
    assert_eq!(config.sources[0].cooldown_secs, DEFAULT_COOLDOWN_SECS);
    assert_eq!(config.sources[0].mode, SourceMode::Dropzone);
}

#[tokio::test]
async fn batch_thresholds_split_and_issue_one_syncfs_and_transaction_per_batch() {
    // File-count threshold: 5 files with max_files=2 -> batches of 2, 2, 1.
    let env = TestEnv::new();
    for index in 0..5u64 {
        let path = env.source_dir.join(format!("f{index}.bin"));
        write_file(&path, format!("content-{index}").as_bytes());
        set_mtime(&path, old_time(120));
    }
    let mut source = env.source(SourceMode::Dropzone, 0);
    source.batch_max_files = 2;
    source.batch_max_bytes = 128 * 1024 * 1024;
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 5);
    assert_eq!(report.batches, 3);
    assert_eq!(report.syncfs_calls, 3);
    assert_eq!(report.transactions, 3);
    assert_eq!(fs::read_dir(&env.source_dir).unwrap().count(), 0);

    // Byte threshold: 5 files of 100 bytes with max_bytes=250 -> 3 batches.
    let env = TestEnv::new();
    for index in 0..5u64 {
        let path = env.source_dir.join(format!("b{index}.bin"));
        let content = format!("{index:0>100}");
        assert_eq!(content.len(), 100);
        write_file(&path, content.as_bytes());
        set_mtime(&path, old_time(120));
    }
    let mut source = env.source(SourceMode::Dropzone, 0);
    source.batch_max_files = 500;
    source.batch_max_bytes = 250;
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 5);
    assert_eq!(report.batches, 3);
    assert_eq!(report.syncfs_calls, 3);
    assert_eq!(report.transactions, 3);
}

#[tokio::test]
async fn symlinks_are_recorded_without_following_targets() {
    let env = TestEnv::new();
    let real = env.source_dir.join("real.txt");
    write_file(&real, b"secret-content");
    set_mtime(&real, old_time(120));
    let outside = env._dir.path().join("outside-secret.txt");
    write_file(&outside, b"outside-content-must-not-be-read");
    let link = env.source_dir.join("link.txt");
    let escape = env.source_dir.join("escape.txt");
    let dangling = env.source_dir.join("dangling.txt");
    std::os::unix::fs::symlink("real.txt", &link).unwrap();
    std::os::unix::fs::symlink(&outside, &escape).unwrap();
    std::os::unix::fs::symlink("missing-target", &dangling).unwrap();
    set_mtime(&link, old_time(120));
    set_mtime(&escape, old_time(120));
    set_mtime(&dangling, old_time(120));

    let source = env.source(SourceMode::Mirror, 0);
    let report = ingest_source(&source, &env.db, &env.store, None)
        .await
        .unwrap();
    assert_eq!(report.files_ingested, 1);
    assert_eq!(report.symlinks_ingested, 3);

    // Only the regular file's bytes became a blob.
    let blobs = env.db.list_blobs().unwrap();
    assert_eq!(blobs.len(), 1);
    assert_eq!(blobs[0].hash, BlobHash::sha256_from_bytes(b"secret-content"));

    let entries = env.db.list_tree_entries("main").unwrap();
    let find_entity = |path: &str| {
        let entry = entries
            .iter()
            .find(|entry| entry.virtual_path == path)
            .unwrap();
        env.db
            .get_entity(entry.entity_id.as_deref().unwrap())
            .unwrap()
            .unwrap()
    };
    let link_entity = find_entity("link.txt");
    assert_eq!(link_entity.kind, EntityKind::Symlink);
    assert!(link_entity.blob_hash.is_none());
    assert_eq!(link_entity.meta.symlink_target.as_deref(), Some("real.txt"));

    let escape_entity = find_entity("escape.txt");
    assert_eq!(escape_entity.kind, EntityKind::Symlink);
    assert_eq!(
        escape_entity.meta.symlink_target.as_deref(),
        Some(outside.to_str().unwrap())
    );

    let dangling_entity = find_entity("dangling.txt");
    assert_eq!(dangling_entity.kind, EntityKind::Symlink);
    assert_eq!(
        dangling_entity.meta.symlink_target.as_deref(),
        Some("missing-target")
    );

    // Mirror never touches source symlinks.
    assert_eq!(fs::read_link(&link).unwrap(), PathBuf::from("real.txt"));
    assert_eq!(fs::read_link(&escape).unwrap(), outside);
    assert_eq!(fs::read_link(&dangling).unwrap(), PathBuf::from("missing-target"));
}

fn wait_for_child_exit(child: &mut std::process::Child, timeout: Duration) -> std::process::ExitStatus {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("watch process did not exit within {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn watch_polls_and_exits_gracefully_on_ctrl_c() {
    let dir = tempfile::tempdir().unwrap();
    let data_root = dir.path().join("data");
    let source_dir = dir.path().join("drop");
    fs::create_dir_all(&source_dir).unwrap();
    let config_path = dir.path().join("snowstor.toml");
    let config = format!(
        r#"
[paths]
data_root = "{data_root}"
sqlite_path = "{data_root}/snowstor.sqlite"

[ingest]
poll_interval_secs = 1

[[sources]]
id = "drop"
mode = "dropzone"
tree = "main"
path = "{source_dir}"
source_host = "testhost"
cooldown_secs = 0
"#,
        data_root = data_root.display(),
        source_dir = source_dir.display(),
    );
    fs::write(&config_path, config).unwrap();

    let migrate = snow_command()
        .arg("--config")
        .arg(&config_path)
        .arg("migrate")
        .output()
        .unwrap();
    assert!(
        migrate.status.success(),
        "migrate failed: {}",
        String::from_utf8_lossy(&migrate.stderr)
    );
    let create_tree = snow_command()
        .arg("--config")
        .arg(&config_path)
        .args(["tree", "create", "main"])
        .output()
        .unwrap();
    assert!(
        create_tree.status.success(),
        "tree create failed: {}",
        String::from_utf8_lossy(&create_tree.stderr)
    );

    let mut child = snow_command()
        .arg("--config")
        .arg(&config_path)
        .arg("watch")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    // Give watch a moment to start, then drop a file while it is polling.
    std::thread::sleep(Duration::from_millis(300));
    let arrived = source_dir.join("arrived.txt");
    write_file(&arrived, b"watched-content");

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if !arrived.exists() {
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("watch did not ingest the file in time");
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGINT);
    }
    let status = wait_for_child_exit(&mut child, Duration::from_secs(10));
    assert!(
        status.success(),
        "watch should exit cleanly after Ctrl+C, got {status:?}"
    );

    let db = SidecarDb::open(data_root.join("snowstor.sqlite")).unwrap();
    let paths = tree_paths(&db, "main");
    assert_eq!(paths, vec!["arrived.txt".to_string()]);
    let entries = db.list_tree_entries("main").unwrap();
    let entity_id = entries[0].entity_id.as_deref().unwrap();
    let entity = db.get_entity(entity_id).unwrap().unwrap();
    assert_eq!(
        entity.blob_hash.as_ref(),
        Some(&BlobHash::sha256_from_bytes(b"watched-content"))
    );
}
