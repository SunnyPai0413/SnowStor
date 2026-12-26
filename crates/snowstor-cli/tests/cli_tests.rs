//! End-to-end CLI tests for all `snow` subcommands.

use std::ffi::CString;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chrono::{Duration as ChronoDuration, Utc};
use snowstor_core::{BlobHash, EntityKind, EntityMeta};
use snowstor_sidecar::{NewEntityInput, SidecarDb};
use snowstor_storage::LocalFsBlobStore;
use tempfile::TempDir;

const ENV_NAMES: [&str; 9] = [
    "SNOWSTOR_CONFIG",
    "SNOWSTOR_DATA_ROOT",
    "SNOWSTOR_SQLITE_PATH",
    "SNOWSTOR_HTTP_BIND",
    "SNOWSTOR_ORPHAN_GRACE_SECS",
    "SNOWSTOR_STAGING_GRACE_SECS",
    "SNOWSTOR_GC_ENABLED",
    "SNOWSTOR_POLL_INTERVAL_SECS",
    "SNOWSTOR_SQLITE_VEC_PATH",
];

fn base_command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_snow"));
    for name in ENV_NAMES {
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

fn stdout_of(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn stderr_of(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn assert_success(output: &Output, context: &str) -> String {
    assert!(
        output.status.success(),
        "{context} failed with {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        stdout_of(output),
        stderr_of(output)
    );
    stdout_of(output)
}

fn assert_failure(output: &Output, context: &str) {
    assert!(
        !output.status.success(),
        "{context} unexpectedly succeeded\nstdout:\n{}\nstderr:\n{}",
        stdout_of(output),
        stderr_of(output)
    );
}

struct CliEnv {
    _dir: TempDir,
    dir: PathBuf,
    data_root: PathBuf,
    sqlite_path: PathBuf,
    config_path: PathBuf,
}

impl CliEnv {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();
        let data_root = dir_path.join("data");
        let sqlite_path = data_root.join("snowstor.sqlite");
        let config_path = dir_path.join("snowstor.toml");
        let env = Self {
            _dir: dir,
            dir: dir_path,
            data_root,
            sqlite_path,
            config_path,
        };
        env.write_config(&env.base_config("127.0.0.1:0", true, 604_800, 604_800));
        env
    }

    fn write_config(&self, contents: &str) {
        fs::write(&self.config_path, contents).unwrap();
    }

    fn base_config(
        &self,
        http_bind: &str,
        gc_enabled: bool,
        orphan_grace_secs: u64,
        staging_grace_secs: u64,
    ) -> String {
        format!(
            r#"
[server]
http_bind = "{http_bind}"

[paths]
data_root = "{data_root}"
sqlite_path = "{sqlite_path}"

[gc]
enabled = {gc_enabled}
orphan_grace_secs = {orphan_grace_secs}
staging_grace_secs = {staging_grace_secs}

[ingest]
poll_interval_secs = 1
"#,
            data_root = self.data_root.display(),
            sqlite_path = self.sqlite_path.display(),
        )
    }

    fn config_with_source(
        &self,
        source_dir: &Path,
        tree: &str,
        mode: &str,
        cooldown_secs: u64,
    ) -> String {
        format!(
            r#"
[server]
http_bind = "127.0.0.1:0"

[paths]
data_root = "{data_root}"
sqlite_path = "{sqlite_path}"

[gc]
enabled = true
orphan_grace_secs = 604800
staging_grace_secs = 604800

[ingest]
poll_interval_secs = 1

[[sources]]
id = "src"
mode = "{mode}"
tree = "{tree}"
path = "{source_dir}"
source_host = "testhost"
cooldown_secs = {cooldown_secs}
batch_max_files = 500
batch_max_bytes = 134217728
"#,
            data_root = self.data_root.display(),
            sqlite_path = self.sqlite_path.display(),
            source_dir = source_dir.display(),
        )
    }

    fn run(&self, args: &[&str]) -> Output {
        let mut command = base_command();
        command.arg("--config").arg(&self.config_path);
        command.args(args);
        command.output().unwrap()
    }

    fn run_with_env(&self, args: &[&str], envs: &[(&str, &str)]) -> Output {
        let mut command = base_command();
        command.arg("--config").arg(&self.config_path);
        command.args(args);
        for (key, value) in envs {
            command.env(key, value);
        }
        command.output().unwrap()
    }
}

fn write_blob_file(data_root: &Path, content: &[u8]) -> (BlobHash, PathBuf) {
    let hash = BlobHash::sha256_from_bytes(content);
    let store = LocalFsBlobStore::new(data_root).unwrap();
    let path = store.resolve_path(&hash);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(&path, content).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o444)).unwrap();
    (hash, path)
}

fn file_meta(mode: u32, mtime: &str) -> EntityMeta {
    EntityMeta {
        mtime: mtime.to_string(),
        mode,
        uid: Some(1000),
        gid: Some(1000),
        symlink_target: None,
    }
}

fn create_file_entity(
    db: &SidecarDb,
    data_root: &Path,
    tree: &str,
    virtual_path: &str,
    content: &[u8],
    mode: u32,
    mtime: &str,
) -> (String, BlobHash, PathBuf) {
    let (hash, blob_path) = write_blob_file(data_root, content);
    db.record_blob(&hash, content.len() as u64).unwrap();
    let meta = file_meta(mode, mtime);
    meta.validate(EntityKind::File).unwrap();
    let input = NewEntityInput::from_meta(EntityKind::File, &meta, Some(hash.clone())).unwrap();
    let entity = db.create_entity(input).unwrap();
    db.set_tree_entry(tree, virtual_path, Some(&entity.id))
        .unwrap();
    (entity.id, hash, blob_path)
}

fn create_symlink_entity(
    db: &SidecarDb,
    tree: &str,
    virtual_path: &str,
    target: &str,
) -> String {
    let meta = EntityMeta {
        mtime: "2026-01-01T00:00:00Z".to_string(),
        mode: 0o777,
        uid: Some(1000),
        gid: Some(1000),
        symlink_target: Some(target.to_string()),
    };
    meta.validate(EntityKind::Symlink).unwrap();
    let input = NewEntityInput::from_meta(EntityKind::Symlink, &meta, None).unwrap();
    let entity = db.create_entity(input).unwrap();
    db.set_tree_entry(tree, virtual_path, Some(&entity.id))
        .unwrap();
    entity.id
}

fn create_group_entity(db: &SidecarDb, tree: &str, virtual_path: &str) -> String {
    let meta = file_meta(0o755, "2026-01-01T00:00:00Z");
    meta.validate(EntityKind::Group).unwrap();
    let input = NewEntityInput::from_meta(EntityKind::Group, &meta, None).unwrap();
    let entity = db.create_entity(input).unwrap();
    db.set_tree_entry(tree, virtual_path, Some(&entity.id))
        .unwrap();
    entity.id
}

fn wait_for_child_exit(child: &mut Child, timeout: Duration) -> std::process::ExitStatus {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("child process did not exit within {timeout:?}");
        }
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn tree_entity_ingest_and_management_commands() {
    let env = CliEnv::new();
    let source_dir = env.dir.join("drop");
    fs::create_dir_all(&source_dir).unwrap();
    env.write_config(&env.config_with_source(&source_dir, "main", "dropzone", 0));

    let out = env.run(&["migrate"]);
    let stdout = assert_success(&out, "migrate");
    assert!(stdout.contains("schema_version:"), "stdout: {stdout}");

    let out = env.run(&["tree", "create", "main"]);
    assert_success(&out, "tree create");
    let out = env.run(&["tree", "list"]);
    let stdout = assert_success(&out, "tree list");
    assert!(stdout.contains("main"), "stdout: {stdout}");
    let out = env.run(&["tree", "create", "Bad/Tree"]);
    assert_failure(&out, "invalid tree create");

    let alpha = source_dir.join("alpha.txt");
    let beta = source_dir.join("beta.txt");
    write_file(&alpha, b"alpha-content");
    write_file(&beta, b"beta-content");
    set_mtime(&alpha, old_time(120));
    set_mtime(&beta, old_time(120));

    let out = env.run(&["ingest"]);
    let stdout = assert_success(&out, "ingest");
    assert!(stdout.contains("files=2"), "stdout: {stdout}");
    assert!(!alpha.exists());
    assert!(!beta.exists());

    let db = SidecarDb::open(&env.sqlite_path).unwrap();
    let entries = db.list_tree_entries("main").unwrap();
    let paths: Vec<_> = entries
        .iter()
        .map(|entry| entry.virtual_path.clone())
        .collect();
    assert_eq!(paths, vec!["alpha.txt".to_string(), "beta.txt".to_string()]);
    let alpha_id = entries
        .iter()
        .find(|entry| entry.virtual_path == "alpha.txt")
        .unwrap()
        .entity_id
        .clone()
        .unwrap();
    let beta_id = entries
        .iter()
        .find(|entry| entry.virtual_path == "beta.txt")
        .unwrap()
        .entity_id
        .clone()
        .unwrap();

    let out = env.run(&["tree", "ls", "main"]);
    let stdout = assert_success(&out, "tree ls");
    assert!(stdout.contains("alpha.txt") && stdout.contains("beta.txt"));
    let out = env.run(&["tree", "ls", "main", "alpha.txt"]);
    let stdout = assert_success(&out, "tree ls prefix");
    assert!(stdout.contains("alpha.txt") && !stdout.contains("beta.txt"));

    let out = env.run(&["entity", "get", &alpha_id]);
    let stdout = assert_success(&out, "entity get");
    assert!(stdout.contains("kind: file"), "stdout: {stdout}");
    assert!(stdout.contains("meta_json:"), "stdout: {stdout}");
    assert!(stdout.contains("versions: 1"), "stdout: {stdout}");

    let before = db.get_entity(&alpha_id).unwrap().unwrap();
    let out = env.run(&[
        "entity", "update", &alpha_id, "--mode", "600", "--uid", "1234", "--gid", "5678",
    ]);
    assert_success(&out, "entity update");
    let after = db.get_entity(&alpha_id).unwrap().unwrap();
    assert_eq!(after.meta.mode, 0o600);
    assert_eq!(after.meta.uid, Some(1234));
    assert_eq!(after.meta.gid, Some(5678));
    assert_eq!(after.meta.mtime, before.meta.mtime);
    assert_eq!(after.blob_hash, before.blob_hash);

    let out = env.run(&["entity", "update", &alpha_id, "--mtime", "not-a-time"]);
    assert_failure(&out, "entity update invalid mtime");
    let out = env.run(&[
        "entity",
        "update",
        &alpha_id,
        "--symlink-target",
        "forbidden",
    ]);
    assert_failure(&out, "entity update symlink target on file");

    let replacement = env.dir.join("replacement.bin");
    write_file(&replacement, b"replacement-content");
    fs::set_permissions(&replacement, fs::Permissions::from_mode(0o640)).unwrap();
    set_mtime(&replacement, old_time(120));
    let replacement_before = fs::symlink_metadata(&replacement).unwrap();
    let out = env.run(&[
        "entity",
        "replace",
        &alpha_id,
        replacement.to_str().unwrap(),
    ]);
    let stdout = assert_success(&out, "entity replace");
    assert!(stdout.contains("version 2"), "stdout: {stdout}");
    let replacement_after = fs::symlink_metadata(&replacement).unwrap();
    assert_eq!(
        replacement_after.permissions().mode() & 0o7777,
        0o640
    );
    assert_eq!(
        replacement_after.modified().unwrap(),
        replacement_before.modified().unwrap()
    );
    assert_eq!(replacement_after.ino(), replacement_before.ino());
    assert_eq!(fs::read(&replacement).unwrap(), b"replacement-content");
    let replaced = db.get_entity(&alpha_id).unwrap().unwrap();
    let expected_hash = BlobHash::sha256_from_bytes(b"replacement-content");
    assert_eq!(replaced.blob_hash, Some(expected_hash.clone()));
    let versions = db.list_entity_versions(&alpha_id).unwrap();
    assert_eq!(versions.len(), 2);
    assert_eq!(versions[1].blob_hash, expected_hash);
    let store = LocalFsBlobStore::new(&env.data_root).unwrap();
    let blob_path = store.resolve_path(&expected_hash);
    assert_eq!(fs::symlink_metadata(&blob_path).unwrap().permissions().mode() & 0o777, 0o444);

    let out = env.run(&["entity", "versions", &alpha_id]);
    let stdout = assert_success(&out, "entity versions");
    assert!(stdout.contains("1\t") && stdout.contains("2\t"));

    let out = env.run(&["entity", "link", &alpha_id, &beta_id, "related"]);
    assert_success(&out, "entity link");
    let relations = db.list_entity_relations(&alpha_id).unwrap();
    assert_eq!(relations.len(), 1);
    assert_eq!(relations[0].rel_name, "related");
    let out = env.run(&["entity", "relations", &alpha_id]);
    let stdout = assert_success(&out, "entity relations");
    assert!(stdout.contains(&alpha_id) && stdout.contains(&beta_id));
    let out = env.run(&["entity", "link", &beta_id, &alpha_id, "cycle"]);
    assert_failure(&out, "entity link cycle");
    let out = env.run(&["entity", "unlink", &alpha_id, &beta_id]);
    assert_success(&out, "entity unlink");
    assert!(db.list_entity_relations(&alpha_id).unwrap().is_empty());

    let out = env.run(&["tree", "mount", "main", "mounted", &beta_id]);
    assert_success(&out, "tree mount entity");
    assert_eq!(
        db.get_tree_entry("main", "mounted")
            .unwrap()
            .unwrap()
            .entity_id
            .as_deref(),
        Some(beta_id.as_str())
    );
    let out = env.run(&["tree", "mount", "main", "emptydir", "-"]);
    assert_success(&out, "tree mount empty dir");
    assert_eq!(
        db.get_tree_entry("main", "emptydir")
            .unwrap()
            .unwrap()
            .entity_id,
        None
    );
    let out = env.run(&["tree", "rm-entry", "main", "mounted"]);
    assert_success(&out, "tree rm-entry");
    assert!(db.get_tree_entry("main", "mounted").unwrap().is_none());
    let out = env.run(&["tree", "rm-entry", "main", "emptydir"]);
    assert_success(&out, "tree rm-entry empty dir");
    assert!(db.get_tree_entry("main", "emptydir").unwrap().is_none());

    let out = env.run(&["entity", "get", "missing-entity"]);
    assert_failure(&out, "entity get missing");
}

#[test]
fn search_and_ai_commands_with_limit_clamping() {
    let env = CliEnv::new();
    let out = env.run(&["migrate"]);
    assert_success(&out, "migrate");
    let db = SidecarDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    let (id1, _, _) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "a.txt",
        b"alpha",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    let (id2, _, _) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "b.txt",
        b"beta",
        0o644,
        "2026-01-01T00:00:00Z",
    );

    let out = env.run(&[
        "ai",
        "set",
        &id1,
        "--description",
        "receipt tax invoice",
        "--tags",
        "archive,receipt",
        "--status",
        "pending",
        "--model",
        "test-model",
    ]);
    assert_success(&out, "ai set pending");
    let semantic = db.get_ai_semantic(&id1).unwrap().unwrap();
    assert_eq!(semantic.description.as_deref(), Some("receipt tax invoice"));
    assert_eq!(semantic.tags_json.as_deref(), Some(r#"["archive","receipt"]"#));
    assert_eq!(semantic.status.as_str(), "pending");
    assert_eq!(semantic.model.as_deref(), Some("test-model"));

    let out = env.run(&[
        "ai",
        "set",
        &id2,
        "--description",
        "other document",
        "--tags",
        r#"["x","y"]"#,
        "--status",
        "done",
        "--model",
        "m2",
    ]);
    assert_success(&out, "ai set done");
    let semantic2 = db.get_ai_semantic(&id2).unwrap().unwrap();
    assert_eq!(semantic2.tags_json.as_deref(), Some(r#"["x","y"]"#));
    assert_eq!(semantic2.status.as_str(), "done");

    let out = env.run(&["ai", "pending"]);
    let stdout = assert_success(&out, "ai pending");
    assert!(stdout.contains(&id1), "stdout: {stdout}");
    assert!(!stdout.contains(&id2), "stdout: {stdout}");

    let out = env.run(&["search", "receipt"]);
    let stdout = assert_success(&out, "search default limit");
    assert!(stdout.contains("limit: 50"), "stdout: {stdout}");
    assert!(stdout.contains(&id1), "stdout: {stdout}");
    let out = env.run(&["search", "receipt", "--limit", "0"]);
    let stdout = assert_success(&out, "search limit low clamp");
    assert!(stdout.contains("limit: 1"), "stdout: {stdout}");
    let out = env.run(&["search", "receipt", "--limit", "999"]);
    let stdout = assert_success(&out, "search limit high clamp");
    assert!(stdout.contains("limit: 200"), "stdout: {stdout}");

    let out = env.run(&["ai", "embed"]);
    let stdout = assert_success(&out, "ai embed pending");
    assert!(stdout.contains("embedded_count: 1"), "stdout: {stdout}");
    assert!(db.get_embedding(&id1).unwrap().is_some());
    assert!(db.get_embedding(&id2).unwrap().is_none());

    let out = env.run(&["ai", "embed", &id2]);
    let stdout = assert_success(&out, "ai embed explicit");
    assert!(stdout.contains(&id2), "stdout: {stdout}");
    assert!(db.get_embedding(&id2).unwrap().is_some());

    let out = env.run(&["ai", "vec-search", "receipt tax", "--limit", "0"]);
    let stdout = assert_success(&out, "ai vec-search low clamp");
    assert!(stdout.contains("limit: 1"), "stdout: {stdout}");
    assert!(stdout.contains("backend: deterministic-cosine"), "stdout: {stdout}");
    assert!(stdout.contains(&id1), "stdout: {stdout}");
    let out = env.run(&["ai", "vec-search", "receipt tax", "--limit", "999"]);
    let stdout = assert_success(&out, "ai vec-search high clamp");
    assert!(stdout.contains("limit: 200"), "stdout: {stdout}");

    let out = env.run(&["ai", "clear", &id1]);
    assert_success(&out, "ai clear");
    assert!(db.get_ai_semantic(&id1).unwrap().is_none());
    let out = env.run(&["search", "receipt"]);
    let stdout = assert_success(&out, "search after clear");
    assert!(!stdout.contains(&id1), "stdout: {stdout}");
    let out = env.run(&["ai", "embed"]);
    let stdout = assert_success(&out, "ai embed none pending");
    assert!(stdout.contains("embedded_count: 0"), "stdout: {stdout}");

    let out = env.run(&["ai", "set", "missing-entity", "--description", "x"]);
    assert_failure(&out, "ai set missing entity");
}

#[test]
fn gc_disabled_skips_all_deletions() {
    let env = CliEnv::new();
    env.write_config(&env.base_config("127.0.0.1:0", false, 604_800, 604_800));
    let db = SidecarDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    let (_, _, _) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "active.txt",
        b"active",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    let (_, orphan_blob_path) = write_blob_file(&env.data_root, b"orphan-disabled");
    set_mtime(&orphan_blob_path, old_time(120));
    let staging_dir = env.data_root.join("staging");
    fs::create_dir_all(&staging_dir).unwrap();
    let staging_file = staging_dir.join("old.tmp");
    write_file(&staging_file, b"staged");
    set_mtime(&staging_file, old_time(120));
    let (entity_hash, entity_blob_path) = write_blob_file(&env.data_root, b"orphan-entity");
    db.record_blob(&entity_hash, b"orphan-entity".len() as u64).unwrap();
    set_mtime(&entity_blob_path, old_time(120));
    let old_at = Utc::now() - ChronoDuration::seconds(3600);
    let meta = file_meta(0o644, "2026-01-01T00:00:00Z");
    db.create_entity_at(
        NewEntityInput::from_meta(EntityKind::File, &meta, Some(entity_hash)).unwrap(),
        old_at,
    )
    .unwrap();
    let orphan_entities_before = db.list_orphan_entities().unwrap().len();
    assert_eq!(orphan_entities_before, 1);

    let out = env.run(&[
        "gc",
        "--prune-orphans",
        "--grace-secs",
        "0",
        "--orphan-grace-secs",
        "0",
    ]);
    let stdout = assert_success(&out, "gc disabled");
    assert!(stdout.contains("skipped"), "stdout: {stdout}");
    assert!(stdout.contains("disabled"), "stdout: {stdout}");
    assert!(orphan_blob_path.exists());
    assert!(entity_blob_path.exists());
    assert!(staging_file.exists());
    assert_eq!(db.list_orphan_entities().unwrap().len(), 1);

    // Global CLI override also disables GC even when the TOML enables it.
    env.write_config(&env.base_config("127.0.0.1:0", true, 604_800, 604_800));
    let mut command = base_command();
    command
        .arg("--config")
        .arg(&env.config_path)
        .args(["--gc-enabled", "false", "gc", "--grace-secs", "0"]);
    let out = command.output().unwrap();
    let stdout = assert_success(&out, "gc disabled via CLI override");
    assert!(stdout.contains("skipped"), "stdout: {stdout}");
    assert!(orphan_blob_path.exists());
    assert!(staging_file.exists());
}

#[test]
fn gc_dry_run_orphan_prune_and_staging_protection() {
    let env = CliEnv::new();
    let db = SidecarDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    let (_, _, active_blob_path) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "active.txt",
        b"active-blob",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    set_mtime(&active_blob_path, old_time(120));

    let (old_hash, old_orphan) = write_blob_file(&env.data_root, b"orphan-old");
    set_mtime(&old_orphan, old_time(120));
    let (young_hash, young_orphan) = write_blob_file(&env.data_root, b"orphan-young");
    set_mtime(&young_orphan, old_time(1));

    let staging_dir = env.data_root.join("staging");
    fs::create_dir_all(&staging_dir).unwrap();
    let staging_young = staging_dir.join("young.tmp");
    let staging_old = staging_dir.join("old.tmp");
    write_file(&staging_young, b"young");
    write_file(&staging_old, b"old");
    set_mtime(&staging_old, old_time(120));

    let (orphan_hash, orphan_entity_blob) = write_blob_file(&env.data_root, b"orphan-entity-blob");
    db.record_blob(&orphan_hash, b"orphan-entity-blob".len() as u64).unwrap();
    set_mtime(&orphan_entity_blob, old_time(120));
    let old_at = Utc::now() - ChronoDuration::seconds(3600);
    let meta = file_meta(0o644, "2026-01-01T00:00:00Z");
    let orphan_entity = db
        .create_entity_at(
            NewEntityInput::from_meta(EntityKind::File, &meta, Some(orphan_hash.clone())).unwrap(),
            old_at,
        )
        .unwrap();
    assert_eq!(db.list_orphan_entities().unwrap().len(), 1);

    let old_rel = format!("blobs/{}", old_hash.blob_rel_path().display());
    let young_rel = format!("blobs/{}", young_hash.blob_rel_path().display());
    let orphan_entity_rel = format!("blobs/{}", orphan_hash.blob_rel_path().display());
    let active_rel = format!("blobs/{}", BlobHash::sha256_from_bytes(b"active-blob").blob_rel_path().display());

    // Dry run reports candidates without deleting anything; staging files
    // within the configured grace period are protected.
    let out = env.run(&["gc", "--grace-secs", "0", "--dry-run"]);
    let stdout = assert_success(&out, "gc dry run");
    assert!(stdout.contains("dry_run=true"), "stdout: {stdout}");
    assert!(stdout.contains(&format!("would_delete: {old_rel}")), "stdout: {stdout}");
    assert!(stdout.contains(&format!("would_delete: {young_rel}")), "stdout: {stdout}");
    assert!(stdout.contains("protected: staging/young.tmp"), "stdout: {stdout}");
    assert!(stdout.contains("protected: staging/old.tmp"), "stdout: {stdout}");
    assert!(!stdout.contains(&format!("deleted: {old_rel}")), "stdout: {stdout}");
    assert!(old_orphan.exists());
    assert!(young_orphan.exists());
    assert!(staging_young.exists());
    assert!(staging_old.exists());

    // Real run deletes orphan blobs but keeps active blobs, orphan entity
    // blobs (default no --prune-orphans), and protected staging files.
    let out = env.run(&["gc", "--grace-secs", "0"]);
    let stdout = assert_success(&out, "gc real");
    assert!(stdout.contains(&format!("deleted: {old_rel}")), "stdout: {stdout}");
    assert!(stdout.contains(&format!("deleted: {young_rel}")), "stdout: {stdout}");
    assert!(!old_orphan.exists());
    assert!(!young_orphan.exists());
    assert!(active_blob_path.exists());
    assert!(orphan_entity_blob.exists());
    assert!(staging_young.exists());
    assert!(staging_old.exists());
    assert_eq!(db.list_orphan_entities().unwrap().len(), 1);
    assert!(stdout.contains(&active_rel) || stdout.contains("skipped="), "stdout: {stdout}");

    // Dry-run orphan pruning reports eligibility but deletes nothing. The
    // global --orphan-grace-secs override feeds [gc].orphan_grace_secs.
    let mut command = base_command();
    command.arg("--config").arg(&env.config_path).args([
        "--orphan-grace-secs",
        "0",
        "gc",
        "--prune-orphans",
        "--grace-secs",
        "0",
        "--dry-run",
    ]);
    let out = command.output().unwrap();
    let stdout = assert_success(&out, "gc orphan dry run");
    assert!(stdout.contains("orphans:"), "stdout: {stdout}");
    assert!(stdout.contains("eligible=1"), "stdout: {stdout}");
    assert!(stdout.contains("pruned=0"), "stdout: {stdout}");
    assert!(db.get_entity(&orphan_entity.id).unwrap().is_some());
    assert!(orphan_entity_blob.exists());

    // Real orphan pruning deletes the entity and then its now-unreferenced blob.
    let out = env.run(&[
        "gc",
        "--prune-orphans",
        "--orphan-grace-secs",
        "0",
        "--grace-secs",
        "0",
    ]);
    let stdout = assert_success(&out, "gc orphan prune");
    assert!(stdout.contains("pruned=1"), "stdout: {stdout}");
    assert!(stdout.contains(&format!("deleted: {orphan_entity_rel}")), "stdout: {stdout}");
    assert!(db.get_entity(&orphan_entity.id).unwrap().is_none());
    assert!(!orphan_entity_blob.exists());

    // Global CLI override can reduce the staging grace period to zero.
    let mut command = base_command();
    command
        .arg("--config")
        .arg(&env.config_path)
        .args(["--staging-grace-secs", "0", "gc", "--grace-secs", "0"]);
    let out = command.output().unwrap();
    let stdout = assert_success(&out, "gc staging override");
    assert!(stdout.contains("deleted: staging/young.tmp"), "stdout: {stdout}");
    assert!(stdout.contains("deleted: staging/old.tmp"), "stdout: {stdout}");
    assert!(!staging_young.exists());
    assert!(!staging_old.exists());
    assert!(active_blob_path.exists());
}

#[test]
fn export_reflink_copy_fallback_symlink_and_empty_dirs() {
    let env = CliEnv::new();
    let db = SidecarDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    let (_, hello_hash, hello_blob) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "docs/hello.txt",
        b"hello export",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    let (_, _, deep_blob) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "docs/sub/deep.bin",
        b"deep bytes",
        0o600,
        "2026-01-02T03:04:05Z",
    );
    create_file_entity(
        &db,
        &env.data_root,
        "main",
        "top.txt",
        b"top",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    create_group_entity(&db, "main", "docs");
    create_symlink_entity(&db, "main", "docs/link.txt", "hello.txt");
    create_symlink_entity(&db, "main", "docs/dangling.txt", "missing-target");
    db.set_tree_entry("main", "empty", None).unwrap();
    let entries_before = db.list_tree_entries("main").unwrap().len();
    let versions_before: usize = db
        .list_entities()
        .unwrap()
        .iter()
        .map(|entity| db.list_entity_versions(&entity.id).unwrap().len())
        .sum();

    let dest = env.dir.join("restore");
    let out = env.run(&["export", "--tree", "main", "--dest", dest.to_str().unwrap()]);
    let stdout = assert_success(&out, "export full tree");
    assert!(stdout.contains("exported:"), "stdout: {stdout}");

    let exported_hello = dest.join("docs/hello.txt");
    assert_eq!(fs::read(&exported_hello).unwrap(), b"hello export");
    assert_eq!(
        fs::symlink_metadata(&exported_hello)
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o644
    );
    let exported_deep = dest.join("docs/sub/deep.bin");
    assert_eq!(fs::read(&exported_deep).unwrap(), b"deep bytes");
    assert_eq!(
        fs::symlink_metadata(&exported_deep)
            .unwrap()
            .permissions()
            .mode()
            & 0o7777,
        0o600
    );
    assert_eq!(fs::read(dest.join("top.txt")).unwrap(), b"top");

    let link = dest.join("docs/link.txt");
    let link_meta = fs::symlink_metadata(&link).unwrap();
    assert!(link_meta.file_type().is_symlink());
    assert_eq!(fs::read_link(&link).unwrap(), PathBuf::from("hello.txt"));
    let dangling = dest.join("docs/dangling.txt");
    assert!(fs::symlink_metadata(&dangling)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(
        fs::read_link(&dangling).unwrap(),
        PathBuf::from("missing-target")
    );
    assert!(!dest.join("docs/missing-target").exists());

    let empty = dest.join("empty");
    assert!(fs::symlink_metadata(&empty).unwrap().file_type().is_dir());
    assert_eq!(fs::read_dir(&empty).unwrap().count(), 0);

    // Subtree export strips the virtual-path prefix into the destination root.
    let dest_sub = env.dir.join("restore-sub");
    let out = env.run(&[
        "export",
        "--tree",
        "main",
        "--virtual-path",
        "docs",
        "--dest",
        dest_sub.to_str().unwrap(),
    ]);
    assert_success(&out, "export subtree");
    assert_eq!(fs::read(dest_sub.join("hello.txt")).unwrap(), b"hello export");
    assert_eq!(fs::read(dest_sub.join("sub/deep.bin")).unwrap(), b"deep bytes");
    assert_eq!(
        fs::read_link(dest_sub.join("link.txt")).unwrap(),
        PathBuf::from("hello.txt")
    );
    assert!(!dest_sub.join("docs").exists());

    // Single file export places the file inside the destination directory.
    let dest_file = env.dir.join("restore-file");
    let out = env.run(&[
        "export",
        "--tree",
        "main",
        "--virtual-path",
        "docs/hello.txt",
        "--dest",
        dest_file.to_str().unwrap(),
    ]);
    assert_success(&out, "export single file");
    assert_eq!(
        fs::read(dest_file.join("hello.txt")).unwrap(),
        b"hello export"
    );

    // Missing virtual path fails cleanly.
    let dest_missing = env.dir.join("restore-missing");
    let out = env.run(&[
        "export",
        "--tree",
        "main",
        "--virtual-path",
        "does/not/exist",
        "--dest",
        dest_missing.to_str().unwrap(),
    ]);
    assert_failure(&out, "export missing virtual path");

    // Copy fallback: export onto a different filesystem when /dev/shm is a
    // separate device, forcing the streaming-copy fallback instead of reflink.
    let shm = Path::new("/dev/shm");
    let shm_dev = fs::metadata(shm).ok().map(|meta| meta.dev());
    let env_dev = fs::metadata(&env.dir).ok().map(|meta| meta.dev());
    let (dest_copy, _shm_guard) = if shm.exists() && shm_dev.is_some() && shm_dev != env_dev {
        let guard = tempfile::Builder::new()
            .prefix("snowstor-export-")
            .tempdir_in(shm)
            .unwrap();
        let path = guard.path().join("out");
        (path, Some(guard))
    } else {
        (env.dir.join("restore-copy"), None)
    };
    let out = env.run(&[
        "export",
        "--tree",
        "main",
        "--dest",
        dest_copy.to_str().unwrap(),
    ]);
    assert_success(&out, "export copy fallback");
    assert_eq!(
        fs::read(dest_copy.join("docs/hello.txt")).unwrap(),
        b"hello export"
    );
    assert_eq!(
        fs::read(dest_copy.join("docs/sub/deep.bin")).unwrap(),
        b"deep bytes"
    );
    assert_eq!(
        fs::read_link(dest_copy.join("docs/link.txt")).unwrap(),
        PathBuf::from("hello.txt")
    );
    assert!(dest_copy.join("empty").is_dir());

    // Export is read-only with respect to the database and stored blobs.
    assert_eq!(db.list_tree_entries("main").unwrap().len(), entries_before);
    let versions_after: usize = db
        .list_entities()
        .unwrap()
        .iter()
        .map(|entity| db.list_entity_versions(&entity.id).unwrap().len())
        .sum();
    assert_eq!(versions_after, versions_before);
    assert_eq!(
        fs::symlink_metadata(&hello_blob).unwrap().permissions().mode() & 0o777,
        0o444
    );
    assert_eq!(fs::read(&hello_blob).unwrap(), b"hello export");
    assert_eq!(
        fs::symlink_metadata(&deep_blob).unwrap().permissions().mode() & 0o777,
        0o444
    );
    assert_eq!(hello_hash, BlobHash::sha256_from_bytes(b"hello export"));
}

#[test]
fn export_refuses_writes_into_blob_store() {
    let env = CliEnv::new();
    let db = SidecarDb::open(&env.sqlite_path).unwrap();

    // 1) Exporting straight into `data_root` with a symlink entry whose
    // virtual path collides with an existing blob must never unlink/replace
    // that blob (nor create earlier entries before refusing).
    db.create_tree("direct").unwrap();
    let (_, direct_hash, direct_blob) = create_file_entity(
        &db,
        &env.data_root,
        "direct",
        "docs/hello.txt",
        b"direct-export-content",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    let direct_rel = direct_hash.blob_rel_path();
    create_symlink_entity(
        &db,
        "direct",
        &format!("blobs/{}", direct_rel.display()),
        "evil-target",
    );

    let out = env.run(&[
        "export",
        "--tree",
        "direct",
        "--dest",
        env.data_root.to_str().unwrap(),
    ]);
    assert_failure(&out, "export symlink entry onto existing blob");
    let direct_meta = fs::symlink_metadata(&direct_blob).unwrap();
    assert!(
        direct_meta.file_type().is_file(),
        "blob was replaced by a non-file: {}",
        direct_blob.display()
    );
    assert_eq!(direct_meta.permissions().mode() & 0o777, 0o444);
    assert_eq!(fs::read(&direct_blob).unwrap(), b"direct-export-content");
    assert!(
        !env.data_root.join("docs").exists(),
        "export should validate all entries before creating any destination paths"
    );

    // 2) A symlinked subdirectory inside `--dest` pointing into `blobs/`
    // must not allow a restored symlink entry to remove/replace a blob.
    db.create_tree("escape-link").unwrap();
    let (_, escape_hash, escape_blob) = create_file_entity(
        &db,
        &env.data_root,
        "escape-link",
        "docs/keep.txt",
        b"escape-export-content",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    let escape_rel = escape_hash.blob_rel_path();
    create_symlink_entity(
        &db,
        "escape-link",
        &format!("escape/{}", escape_rel.display()),
        "evil-target",
    );
    let escape_dest = env.dir.join("escape-dest");
    fs::create_dir_all(&escape_dest).unwrap();
    symlink(env.data_root.join("blobs"), escape_dest.join("escape")).unwrap();

    let out = env.run(&[
        "export",
        "--tree",
        "escape-link",
        "--dest",
        escape_dest.to_str().unwrap(),
    ]);
    assert_failure(&out, "export symlink entry through dest symlink into blobs");
    let escape_meta = fs::symlink_metadata(&escape_blob).unwrap();
    assert!(
        escape_meta.file_type().is_file(),
        "blob was replaced by a non-file: {}",
        escape_blob.display()
    );
    assert_eq!(escape_meta.permissions().mode() & 0o777, 0o444);
    assert_eq!(fs::read(&escape_blob).unwrap(), b"escape-export-content");

    // 3) Directory restoration through the same symlinked parent must not
    // create any directory under `blobs/`.
    db.create_tree("escape-dir").unwrap();
    db.set_tree_entry("escape-dir", "escape/fresh-dir/nested", None)
        .unwrap();
    let out = env.run(&[
        "export",
        "--tree",
        "escape-dir",
        "--dest",
        escape_dest.to_str().unwrap(),
    ]);
    assert_failure(&out, "export directory through dest symlink into blobs");
    assert!(
        !env.data_root.join("blobs/fresh-dir").exists(),
        "export created a directory inside blobs/"
    );

    // 4) `--dest` located inside `blobs/` is rejected before creating it.
    db.create_tree("inside").unwrap();
    db.set_tree_entry("inside", "sub", None).unwrap();
    let inside_dest = env.data_root.join("blobs/exported-here");
    let out = env.run(&[
        "export",
        "--tree",
        "inside",
        "--dest",
        inside_dest.to_str().unwrap(),
    ]);
    assert_failure(&out, "export into blobs subdirectory");
    assert!(
        !inside_dest.exists(),
        "export created destination inside blobs/"
    );

    // 5) A destination symlink pointing at `blobs/` is rejected without
    // creating anything beneath it.
    let link_dest = env.dir.join("dest-link");
    symlink(env.data_root.join("blobs"), &link_dest).unwrap();
    let out = env.run(&[
        "export",
        "--tree",
        "inside",
        "--dest",
        link_dest.to_str().unwrap(),
    ]);
    assert_failure(&out, "export into blobs via dest symlink");
    assert!(
        !env.data_root.join("blobs/sub").exists(),
        "export created a directory inside blobs/ via dest symlink"
    );
}

#[test]
fn config_precedence_cli_env_toml_and_default() {
    let env = CliEnv::new();
    let toml_data = env.dir.join("toml_data");
    let toml_sqlite = toml_data.join("toml.sqlite");
    let env_data = env.dir.join("env_data");
    let env_sqlite = env_data.join("env.sqlite");
    let cli_data = env.dir.join("cli_data");
    let cli_sqlite = cli_data.join("cli.sqlite");
    env.write_config(&format!(
        r#"
[paths]
data_root = "{}"
sqlite_path = "{}"
"#,
        toml_data.display(),
        toml_sqlite.display()
    ));

    // CLI overrides win over env and TOML.
    let mut command = base_command();
    command
        .arg("--config")
        .arg(&env.config_path)
        .arg("--data-root")
        .arg(&cli_data)
        .arg("--sqlite-path")
        .arg(&cli_sqlite)
        .env("SNOWSTOR_DATA_ROOT", &env_data)
        .env("SNOWSTOR_SQLITE_PATH", &env_sqlite)
        .arg("migrate");
    let out = command.output().unwrap();
    assert_success(&out, "migrate CLI override");
    assert!(cli_sqlite.exists());
    assert!(!toml_sqlite.exists());
    assert!(!env_sqlite.exists());

    // Env overrides win over TOML.
    let out = env.run_with_env(
        &["migrate"],
        &[
            ("SNOWSTOR_DATA_ROOT", env_data.to_str().unwrap()),
            ("SNOWSTOR_SQLITE_PATH", env_sqlite.to_str().unwrap()),
        ],
    );
    assert_success(&out, "migrate env override");
    assert!(env_sqlite.exists());
    assert!(!toml_sqlite.exists());

    // TOML wins over defaults.
    let out = env.run(&["migrate"]);
    assert_success(&out, "migrate TOML");
    assert!(toml_sqlite.exists());

    // Defaults are relative to the working directory.
    let default_cwd = env.dir.join("default-cwd");
    fs::create_dir_all(&default_cwd).unwrap();
    let mut command = base_command();
    command.current_dir(&default_cwd).arg("migrate");
    let out = command.output().unwrap();
    assert_success(&out, "migrate defaults");
    assert!(default_cwd
        .join("snowstor-data/snowstor.sqlite")
        .exists());

    // SNOWSTOR_CONFIG selects the TOML file; an explicit --config wins.
    let cfg_a = env.dir.join("cfg-a.toml");
    let cfg_b = env.dir.join("cfg-b.toml");
    let sqlite_a = env.dir.join("a/a.sqlite");
    let sqlite_b = env.dir.join("b/b.sqlite");
    write_file(
        &cfg_a,
        format!(
            "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n",
            env.dir.join("a").display(),
            sqlite_a.display()
        )
        .as_bytes(),
    );
    write_file(
        &cfg_b,
        format!(
            "[paths]\ndata_root = \"{}\"\nsqlite_path = \"{}\"\n",
            env.dir.join("b").display(),
            sqlite_b.display()
        )
        .as_bytes(),
    );
    let mut command = base_command();
    command
        .current_dir(&env.dir)
        .env("SNOWSTOR_CONFIG", &cfg_a)
        .arg("migrate");
    let out = command.output().unwrap();
    assert_success(&out, "migrate SNOWSTOR_CONFIG");
    assert!(sqlite_a.exists());

    let mut command = base_command();
    command
        .current_dir(&env.dir)
        .env("SNOWSTOR_CONFIG", &cfg_a)
        .arg("--config")
        .arg(&cfg_b)
        .arg("migrate");
    let out = command.output().unwrap();
    assert_success(&out, "migrate explicit config wins");
    assert!(sqlite_b.exists());
}

#[test]
fn serve_start_stop_health_and_no_storage_dirs_created() {
    let env = CliEnv::new();
    // Port 1 would require privileges; the CLI override to port 0 must win.
    env.write_config(&env.base_config("127.0.0.1:1", true, 604_800, 604_800));
    let mut child = base_command()
        .arg("--config")
        .arg(&env.config_path)
        .args(["--http-bind", "127.0.0.1:0", "serve"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert!(
        line.contains("listening on http://"),
        "unexpected serve line: {line:?}"
    );
    let address: SocketAddr = line
        .split("http://")
        .nth(1)
        .unwrap()
        .trim()
        .parse()
        .unwrap();

    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(5)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .write_all(
            format!(
                "GET /v1/health HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
                address
            )
            .as_bytes(),
        )
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "response: {response}");
    assert!(
        response.contains(r#""status":"degraded""#),
        "response: {response}"
    );
    assert!(
        response.contains(r#""schema_version":1"#),
        "response: {response}"
    );
    assert!(
        response.contains(r#""vec_backend":"deterministic-cosine""#),
        "response: {response}"
    );
    assert!(
        !env.data_root.join("blobs").exists(),
        "serve must not create blobs/"
    );
    assert!(
        !env.data_root.join("staging").exists(),
        "serve must not create staging/"
    );

    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGINT);
    }
    let status = wait_for_child_exit(&mut child, Duration::from_secs(10));
    assert!(status.success(), "serve should shut down cleanly: {status:?}");
    assert!(!env.data_root.join("blobs").exists());
    assert!(!env.data_root.join("staging").exists());
}

#[test]
fn invalid_sqlite_vec_path_warns_and_falls_back() {
    let env = CliEnv::new();
    env.write_config(&format!(
        r#"
[paths]
data_root = "{}"
sqlite_path = "{}"

[ai]
sqlite_vec_path = "/nonexistent/snowstor-missing-vec0.so"
"#,
        env.data_root.display(),
        env.sqlite_path.display()
    ));
    let out = env.run(&["migrate"]);
    let stdout = assert_success(&out, "migrate invalid sqlite_vec_path");
    let stderr = stderr_of(&out);
    assert!(stdout.contains("schema_version:"), "stdout: {stdout}");
    assert!(stderr.contains("warning"), "stderr: {stderr}");
    assert!(
        stderr.contains("sqlite-vec") || stderr.contains("extension"),
        "stderr: {stderr}"
    );
    let db = SidecarDb::open(&env.sqlite_path).unwrap();
    assert_eq!(
        db.vec_backend(),
        snowstor_sidecar::VecBackend::DeterministicCosine
    );
}

#[test]
fn watch_subcommand_polls_and_stops_gracefully() {
    let env = CliEnv::new();
    let source_dir = env.dir.join("watch-drop");
    fs::create_dir_all(&source_dir).unwrap();
    env.write_config(&env.config_with_source(&source_dir, "main", "dropzone", 0));
    let out = env.run(&["migrate"]);
    assert_success(&out, "watch migrate");
    let out = env.run(&["tree", "create", "main"]);
    assert_success(&out, "watch tree create");

    let mut child = base_command()
        .arg("--config")
        .arg(&env.config_path)
        .arg("watch")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let arrived = source_dir.join("arrived.txt");
    write_file(&arrived, b"watch-cli-content");

    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if !arrived.exists() {
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("snow watch did not ingest the file in time");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGINT);
    }
    let status = wait_for_child_exit(&mut child, Duration::from_secs(10));
    assert!(status.success(), "watch should exit cleanly: {status:?}");

    let db = SidecarDb::open(&env.sqlite_path).unwrap();
    let entries = db.list_tree_entries("main").unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].virtual_path, "arrived.txt");
}
