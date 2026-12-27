//! End-to-end CLI tests for all `snow` subcommands.

use std::ffi::CString;
use std::fs;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use chrono::{Duration as ChronoDuration, Utc};
use snowstor_core::{BlobHash, EntityKind, EntityMeta};
use snowstor_db::{MetaDb, NewEntityInput};
use snowstor_storage::LocalFsBlobStore;
use tempfile::TempDir;

const ENV_NAMES: [&str; 8] = [
    "SNOWSTOR_CONFIG",
    "SNOWSTOR_DATA_ROOT",
    "SNOWSTOR_SQLITE_PATH",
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
        env.write_config(&env.base_config(true, 604_800, 604_800));
        env
    }

    fn write_config(&self, contents: &str) {
        fs::write(&self.config_path, contents).unwrap();
    }

    fn base_config(
        &self,
        gc_enabled: bool,
        orphan_grace_secs: u64,
        staging_grace_secs: u64,
    ) -> String {
        format!(
            r#"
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
    db: &MetaDb,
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

fn create_symlink_entity(db: &MetaDb, tree: &str, virtual_path: &str, target: &str) -> String {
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

fn create_group_entity(db: &MetaDb, tree: &str, virtual_path: &str) -> String {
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
    let stdout = assert_success(&out, "tree create");
    assert!(
        stdout.contains("created tree main (id=1)"),
        "stdout: {stdout}"
    );
    assert!(!stdout.contains("mode"), "stdout: {stdout}");
    let out = env.run(&["tree", "list"]);
    let stdout = assert_success(&out, "tree list");
    assert!(stdout.contains("main\t1\t"), "stdout: {stdout}");
    assert!(!stdout.contains("mode"), "stdout: {stdout}");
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

    let db = MetaDb::open(&env.sqlite_path).unwrap();
    let tree = db.get_tree_by_name("main").unwrap().unwrap();
    assert_eq!(tree.id, 1);
    assert_eq!(db.get_tree_by_id(1).unwrap().unwrap(), tree);
    let entries = db.list_tree_entries("main").unwrap();
    assert!(entries.iter().all(|entry| entry.tree_id == 1));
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
    assert_eq!(replacement_after.permissions().mode() & 0o7777, 0o640);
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
    assert_eq!(
        fs::symlink_metadata(&blob_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o444
    );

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
    let db = MetaDb::open(&env.sqlite_path).unwrap();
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
    assert_eq!(
        semantic.tags_json.as_deref(),
        Some(r#"["archive","receipt"]"#)
    );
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
    assert_failure(&out, "removed ai embed subcommand");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("embed") || stderr.contains("unrecognized subcommand"),
        "stderr: {stderr}"
    );

    let out = env.run(&[
        "ai",
        "set-vec",
        "--entity",
        &id1,
        "--model",
        "m1",
        "--vec",
        "[3.0, 4.0]",
    ]);
    let stdout = assert_success(&out, "ai set-vec --vec");
    assert!(stdout.contains(&id1), "stdout: {stdout}");
    assert!(stdout.contains("model=m1"), "stdout: {stdout}");
    assert!(stdout.contains("dim=2"), "stdout: {stdout}");
    let stored1 = db.get_embedding(&id1).unwrap().unwrap();
    assert_eq!(stored1.model, "m1");
    assert_eq!(stored1.dim, 2);
    assert!((stored1.embedding[0] - 0.6).abs() < 1e-5);
    assert!((stored1.embedding[1] - 0.8).abs() < 1e-5);

    let vector_file = env.dir.join("id2-vector.json");
    fs::write(&vector_file, "[0.0, 2.0]").unwrap();
    let out = env.run(&[
        "ai",
        "set-vec",
        "--entity",
        &id2,
        "--model",
        "m2",
        "--file",
        vector_file.to_str().unwrap(),
    ]);
    let stdout = assert_success(&out, "ai set-vec --file");
    assert!(stdout.contains(&id2), "stdout: {stdout}");
    let stored2 = db.get_embedding(&id2).unwrap().unwrap();
    assert_eq!(stored2.model, "m2");
    assert!((stored2.embedding[0]).abs() < 1e-5);
    assert!((stored2.embedding[1] - 1.0).abs() < 1e-5);

    // set-vec error paths.
    let out = env.run(&["ai", "set-vec", "--entity", &id1, "--model", "m"]);
    assert_failure(&out, "ai set-vec missing vector");
    let out = env.run(&[
        "ai",
        "set-vec",
        "--entity",
        &id1,
        "--model",
        "m",
        "--vec",
        "[1.0, 0.0]",
        "--file",
        vector_file.to_str().unwrap(),
    ]);
    assert_failure(&out, "ai set-vec both vector sources");
    let out = env.run(&[
        "ai", "set-vec", "--entity", &id1, "--model", "m", "--vec", "not-json",
    ]);
    assert_failure(&out, "ai set-vec invalid json");
    let out = env.run(&[
        "ai",
        "set-vec",
        "--entity",
        &id1,
        "--model",
        "m",
        "--vec",
        "[0.0, 0.0]",
    ]);
    assert_failure(&out, "ai set-vec zero vector");
    let out = env.run(&[
        "ai",
        "set-vec",
        "--entity",
        &id1,
        "--model",
        "m",
        "--file",
        env.dir.join("missing-vector.json").to_str().unwrap(),
    ]);
    assert_failure(&out, "ai set-vec missing file");
    let out = env.run(&[
        "ai",
        "set-vec",
        "--entity",
        "missing-entity",
        "--model",
        "m",
        "--vec",
        "[1.0, 0.0]",
    ]);
    assert_failure(&out, "ai set-vec missing entity");

    let out = env.run(&["ai", "vec-search", "--vec", "[6.0, 8.0]", "--limit", "0"]);
    let stdout = assert_success(&out, "ai vec-search --vec low clamp");
    assert!(stdout.contains("limit: 1"), "stdout: {stdout}");
    assert!(stdout.contains("backend: exact-cosine"), "stdout: {stdout}");
    assert!(stdout.contains(&id1), "stdout: {stdout}");
    assert!(!stdout.contains(&id2), "stdout: {stdout}");

    let query_file = env.dir.join("query-vector.json");
    fs::write(&query_file, "[0.0, 5.0]").unwrap();
    let out = env.run(&[
        "ai",
        "vec-search",
        "--file",
        query_file.to_str().unwrap(),
        "--limit",
        "999",
    ]);
    let stdout = assert_success(&out, "ai vec-search --file high clamp");
    assert!(stdout.contains("limit: 200"), "stdout: {stdout}");
    let id2_pos = stdout.find(&id2).expect("id2 result line");
    let id1_pos = stdout.find(&id1).expect("id1 result line");
    assert!(id2_pos < id1_pos, "stdout: {stdout}");

    // vec-search error paths.
    let out = env.run(&["ai", "vec-search", "--limit", "5"]);
    assert_failure(&out, "ai vec-search missing vector");
    let out = env.run(&[
        "ai",
        "vec-search",
        "--vec",
        "[1.0, 0.0]",
        "--file",
        query_file.to_str().unwrap(),
    ]);
    assert_failure(&out, "ai vec-search both vector sources");
    let out = env.run(&["ai", "vec-search", "--vec", "not-json"]);
    assert_failure(&out, "ai vec-search invalid json");
    let out = env.run(&["ai", "vec-search", "--vec", "[0.0, 0.0]"]);
    assert_failure(&out, "ai vec-search zero vector");
    let out = env.run(&[
        "ai",
        "vec-search",
        "--file",
        env.dir.join("missing-query.json").to_str().unwrap(),
    ]);
    assert_failure(&out, "ai vec-search missing file");

    let out = env.run(&["ai", "clear", &id1]);
    assert_success(&out, "ai clear");
    assert!(db.get_ai_semantic(&id1).unwrap().is_none());
    let out = env.run(&["search", "receipt"]);
    let stdout = assert_success(&out, "search after clear");
    assert!(!stdout.contains(&id1), "stdout: {stdout}");
    let out = env.run(&["ai", "pending"]);
    let stdout = assert_success(&out, "ai pending after clear");
    assert!(!stdout.contains(&id1), "stdout: {stdout}");

    let out = env.run(&["ai", "set", "missing-entity", "--description", "x"]);
    assert_failure(&out, "ai set missing entity");
}

#[test]
fn gc_disabled_skips_all_deletions() {
    let env = CliEnv::new();
    env.write_config(&env.base_config(false, 604_800, 604_800));
    let db = MetaDb::open(&env.sqlite_path).unwrap();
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
    db.record_blob(&entity_hash, b"orphan-entity".len() as u64)
        .unwrap();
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
    assert!(
        !env.data_root.join("views").exists(),
        "disabled gc must not materialize views"
    );
    assert!(orphan_blob_path.exists());
    assert!(entity_blob_path.exists());
    assert!(staging_file.exists());
    assert_eq!(db.list_orphan_entities().unwrap().len(), 1);

    // Global CLI override also disables GC even when the TOML enables it.
    env.write_config(&env.base_config(true, 604_800, 604_800));
    let mut command = base_command();
    command.arg("--config").arg(&env.config_path).args([
        "--gc-enabled",
        "false",
        "gc",
        "--grace-secs",
        "0",
    ]);
    let out = command.output().unwrap();
    let stdout = assert_success(&out, "gc disabled via CLI override");
    assert!(stdout.contains("skipped"), "stdout: {stdout}");
    assert!(orphan_blob_path.exists());
    assert!(staging_file.exists());
}

#[test]
fn gc_dry_run_orphan_prune_and_staging_protection() {
    let env = CliEnv::new();
    let db = MetaDb::open(&env.sqlite_path).unwrap();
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
    db.record_blob(&orphan_hash, b"orphan-entity-blob".len() as u64)
        .unwrap();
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
    let active_rel = format!(
        "blobs/{}",
        BlobHash::sha256_from_bytes(b"active-blob")
            .blob_rel_path()
            .display()
    );

    // Dry run reports candidates without deleting anything; staging files
    // within the configured grace period are protected. The pre-GC
    // materialize step also runs in dry-run mode and must not touch the disk.
    let out = env.run(&["gc", "--grace-secs", "0", "--dry-run"]);
    let stdout = assert_success(&out, "gc dry run");
    assert!(stdout.contains("dry_run=true"), "stdout: {stdout}");
    assert!(
        stdout.contains(
            "materialize dry_run=true linked=1 unchanged=0 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert!(
        !env.data_root.join("views").exists(),
        "gc --dry-run must not create views/ or projected links"
    );
    assert!(
        stdout.contains(&format!("would_delete: {old_rel}")),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains(&format!("would_delete: {young_rel}")),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains("protected: staging/young.tmp"),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains("protected: staging/old.tmp"),
        "stdout: {stdout}"
    );
    assert!(
        !stdout.contains(&format!("deleted: {old_rel}")),
        "stdout: {stdout}"
    );
    assert!(old_orphan.exists());
    assert!(young_orphan.exists());
    assert!(staging_young.exists());
    assert!(staging_old.exists());

    // Real run deletes orphan blobs but keeps active blobs, orphan entity
    // blobs (default no --prune-orphans), and protected staging files.
    let out = env.run(&["gc", "--grace-secs", "0"]);
    let stdout = assert_success(&out, "gc real");
    assert!(
        stdout.contains(&format!("deleted: {old_rel}")),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains(&format!("deleted: {young_rel}")),
        "stdout: {stdout}"
    );
    assert!(!old_orphan.exists());
    assert!(!young_orphan.exists());
    assert!(active_blob_path.exists());
    assert!(orphan_entity_blob.exists());
    assert!(staging_young.exists());
    assert!(staging_old.exists());
    assert_eq!(db.list_orphan_entities().unwrap().len(), 1);
    assert!(
        stdout.contains(&active_rel) || stdout.contains("skipped="),
        "stdout: {stdout}"
    );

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
    assert!(
        stdout.contains(&format!("deleted: {orphan_entity_rel}")),
        "stdout: {stdout}"
    );
    assert!(db.get_entity(&orphan_entity.id).unwrap().is_none());
    assert!(!orphan_entity_blob.exists());

    // Global CLI override can reduce the staging grace period to zero.
    let mut command = base_command();
    command.arg("--config").arg(&env.config_path).args([
        "--staging-grace-secs",
        "0",
        "gc",
        "--grace-secs",
        "0",
    ]);
    let out = command.output().unwrap();
    let stdout = assert_success(&out, "gc staging override");
    assert!(
        stdout.contains("deleted: staging/young.tmp"),
        "stdout: {stdout}"
    );
    assert!(
        stdout.contains("deleted: staging/old.tmp"),
        "stdout: {stdout}"
    );
    assert!(!staging_young.exists());
    assert!(!staging_old.exists());
    assert!(active_blob_path.exists());
}

#[test]
fn export_reflink_copy_fallback_symlink_and_empty_dirs() {
    let env = CliEnv::new();
    let db = MetaDb::open(&env.sqlite_path).unwrap();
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
    assert_eq!(
        fs::read(dest_sub.join("hello.txt")).unwrap(),
        b"hello export"
    );
    assert_eq!(
        fs::read(dest_sub.join("sub/deep.bin")).unwrap(),
        b"deep bytes"
    );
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
        fs::symlink_metadata(&hello_blob)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o444
    );
    assert_eq!(fs::read(&hello_blob).unwrap(), b"hello export");
    assert_eq!(
        fs::symlink_metadata(&deep_blob)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o444
    );
    assert_eq!(hello_hash, BlobHash::sha256_from_bytes(b"hello export"));
}

#[test]
fn export_refuses_writes_into_blob_store() {
    let env = CliEnv::new();
    let db = MetaDb::open(&env.sqlite_path).unwrap();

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
    assert!(default_cwd.join("snowstor-data/snowstor.sqlite").exists());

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
fn serve_subcommand_and_http_bind_flag_are_rejected() {
    let env = CliEnv::new();

    let out = env.run(&["serve"]);
    assert_failure(&out, "removed serve subcommand");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("serve") || stderr.contains("unrecognized subcommand"),
        "stderr: {stderr}"
    );

    let out = env.run(&["--http-bind", "127.0.0.1:0", "migrate"]);
    assert_failure(&out, "removed --http-bind flag");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("http-bind") || stderr.contains("unexpected argument"),
        "stderr: {stderr}"
    );
}

#[test]
fn snowstor_http_bind_env_no_longer_affects_config() {
    let env = CliEnv::new();

    // An empty legacy bind value used to fail config validation; it is now
    // completely ignored by the local-only configuration model.
    let out = env.run_with_env(&["migrate"], &[("SNOWSTOR_HTTP_BIND", "")]);
    let stdout = assert_success(&out, "migrate with empty SNOWSTOR_HTTP_BIND");
    assert!(stdout.contains("schema_version:"), "stdout: {stdout}");

    let out = env.run_with_env(&["migrate"], &[("SNOWSTOR_HTTP_BIND", "0.0.0.0:18080")]);
    assert_success(&out, "migrate with SNOWSTOR_HTTP_BIND");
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
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    assert_eq!(db.vec_backend(), snowstor_db::VecBackend::ExactCosine);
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

    let db = MetaDb::open(&env.sqlite_path).unwrap();
    let entries = db.list_tree_entries("main").unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].virtual_path, "arrived.txt");

    let view = env.data_root.join("views/main/arrived.txt");
    assert_eq!(fs::read(&view).unwrap(), b"watch-cli-content");
    let entity = db
        .get_entity(entries[0].entity_id.as_deref().unwrap())
        .unwrap()
        .unwrap();
    let blob = LocalFsBlobStore::new(&env.data_root)
        .unwrap()
        .resolve_path(entity.blob_hash.as_ref().unwrap());
    assert_eq!(
        fs::symlink_metadata(&view).unwrap().ino(),
        fs::symlink_metadata(&blob).unwrap().ino()
    );
}

#[test]
fn materialize_incremental_hardlink_projection_and_cleanup() {
    let env = CliEnv::new();
    let out = env.run(&["migrate"]);
    assert_success(&out, "materialize migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    db.create_tree("other").unwrap();

    let (_, _, hello_blob_v1) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "docs/hello.txt",
        b"hello materialize v1",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    let (_, _, deep_blob) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "docs/sub/deep.bin",
        b"deep materialize",
        0o600,
        "2026-01-02T00:00:00Z",
    );
    let (top_entity_id, _, top_blob) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "top.txt",
        b"top materialize",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    create_group_entity(&db, "main", "docs");
    create_symlink_entity(&db, "main", "docs/link.txt", "hello.txt");
    create_symlink_entity(&db, "main", "docs/dangling.txt", "missing-target");
    let outside = env.dir.join("outside-target.txt");
    write_file(&outside, b"outside sentinel");
    create_symlink_entity(&db, "main", "escape.txt", outside.to_str().unwrap());
    db.set_tree_entry("main", "empty", None).unwrap();

    // Another tree must not be projected by `--tree main`.
    create_file_entity(
        &db,
        &env.data_root,
        "other",
        "other.txt",
        b"other tree",
        0o644,
        "2026-01-01T00:00:00Z",
    );

    let views = env.data_root.join("views");
    let main_view = views.join("main");
    let out = env.run(&["materialize", "--tree", "main", "--dry-run"]);
    let stdout = assert_success(&out, "initial materialize dry-run");
    assert!(
        stdout.contains(
            "materialize dry_run=true linked=3 unchanged=0 unlinked=0 dirs_created=3 dirs_removed=0 symlinks_updated=3"
        ),
        "stdout: {stdout}"
    );
    assert!(
        !views.exists(),
        "dry-run must not create views/ or any projected path"
    );

    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize --tree main");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=3 unchanged=0 unlinked=0 dirs_created=3 dirs_removed=0 symlinks_updated=3"
        ),
        "stdout: {stdout}"
    );
    assert!(
        !views.join("other").exists(),
        "unselected tree was projected"
    );

    // Files are hardlinks to blobs (same dev/ino), empty/group dirs are real
    // directories, and symlinks are recreated without following targets.
    let hello_view = main_view.join("docs/hello.txt");
    assert_eq!(fs::read(&hello_view).unwrap(), b"hello materialize v1");
    let hello_view_meta = fs::symlink_metadata(&hello_view).unwrap();
    let hello_blob_meta = fs::symlink_metadata(&hello_blob_v1).unwrap();
    assert_eq!(hello_view_meta.dev(), hello_blob_meta.dev());
    assert_eq!(hello_view_meta.ino(), hello_blob_meta.ino());
    assert_eq!(
        fs::read(main_view.join("docs/sub/deep.bin")).unwrap(),
        b"deep materialize"
    );
    assert_eq!(
        fs::symlink_metadata(main_view.join("docs/sub/deep.bin"))
            .unwrap()
            .ino(),
        fs::symlink_metadata(&deep_blob).unwrap().ino()
    );
    let docs_meta = fs::symlink_metadata(main_view.join("docs")).unwrap();
    assert!(docs_meta.file_type().is_dir());
    let empty_meta = fs::symlink_metadata(main_view.join("empty")).unwrap();
    assert!(empty_meta.file_type().is_dir());
    assert_eq!(fs::read_dir(main_view.join("empty")).unwrap().count(), 0);
    let link_path = main_view.join("docs/link.txt");
    assert!(fs::symlink_metadata(&link_path)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(
        fs::read_link(&link_path).unwrap(),
        PathBuf::from("hello.txt")
    );
    let dangling_path = main_view.join("docs/dangling.txt");
    assert!(fs::symlink_metadata(&dangling_path)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(
        fs::read_link(&dangling_path).unwrap(),
        PathBuf::from("missing-target")
    );
    let escape_path = main_view.join("escape.txt");
    assert!(fs::symlink_metadata(&escape_path)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(fs::read_link(&escape_path).unwrap(), outside);
    assert_eq!(fs::read(&outside).unwrap(), b"outside sentinel");

    // A second materialize run skips unchanged entries and preserves the same
    // hardlink inode (no unlink/relink churn).
    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize unchanged");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=0 unchanged=9 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert_eq!(
        fs::symlink_metadata(&hello_view).unwrap().ino(),
        hello_blob_meta.ino()
    );

    // Content change: replace the file entity at the same virtual path.
    let (_, _, hello_blob_v2) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "docs/hello.txt",
        b"hello materialize v2 changed",
        0o644,
        "2026-01-03T00:00:00Z",
    );
    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize content change");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=1 unchanged=8 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert_eq!(
        fs::read(&hello_view).unwrap(),
        b"hello materialize v2 changed"
    );
    assert_eq!(
        fs::symlink_metadata(&hello_view).unwrap().ino(),
        fs::symlink_metadata(&hello_blob_v2).unwrap().ino()
    );

    // Symlink target change updates the projected symlink atomically.
    create_symlink_entity(&db, "main", "docs/link.txt", "escape.txt");
    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize symlink retarget");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=0 unchanged=8 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=1"
        ),
        "stdout: {stdout}"
    );
    assert_eq!(
        fs::read_link(&link_path).unwrap(),
        PathBuf::from("escape.txt")
    );

    // Type change symlink -> directory.
    db.set_tree_entry("main", "escape.txt", None).unwrap();
    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize symlink to dir");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=0 unchanged=8 unlinked=0 dirs_created=1 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert!(fs::symlink_metadata(&escape_path)
        .unwrap()
        .file_type()
        .is_dir());
    assert_eq!(fs::read(&outside).unwrap(), b"outside sentinel");

    // Type change empty directory -> file (hardlinked to the existing top blob).
    db.set_tree_entry("main", "empty", Some(&top_entity_id))
        .unwrap();
    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize dir to file");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=1 unchanged=8 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    let empty_as_file = main_view.join("empty");
    assert_eq!(fs::read(&empty_as_file).unwrap(), b"top materialize");
    assert_eq!(
        fs::symlink_metadata(&empty_as_file).unwrap().ino(),
        fs::symlink_metadata(&top_blob).unwrap().ino()
    );

    // Add a valid empty directory that stale cleanup must preserve.
    db.set_tree_entry("main", "keep-empty", None).unwrap();
    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize add empty dir");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=0 unchanged=9 unlinked=0 dirs_created=1 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );

    // Remove a file (and its implicit now-empty parent), a stale symlink, and
    // a stale directory. The valid empty directory must survive.
    db.remove_tree_entry("main", "docs/sub/deep.bin").unwrap();
    db.remove_tree_entry("main", "docs/dangling.txt").unwrap();
    db.remove_tree_entry("main", "escape.txt").unwrap();
    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize stale cleanup");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=0 unchanged=6 unlinked=2 dirs_created=0 dirs_removed=2 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert!(!main_view.join("docs/sub").exists());
    assert!(!main_view.join("docs/dangling.txt").exists());
    assert!(!main_view.join("escape.txt").exists());
    assert!(main_view.join("keep-empty").is_dir());
    assert_eq!(
        fs::read_dir(main_view.join("keep-empty")).unwrap().count(),
        0
    );
    assert!(empty_as_file.is_file());

    // Dry-run computes identical statistics without creating/removing anything.
    create_file_entity(
        &db,
        &env.data_root,
        "main",
        "dry.txt",
        b"dry run file",
        0o644,
        "2026-01-04T00:00:00Z",
    );
    db.remove_tree_entry("main", "top.txt").unwrap();
    let top_view = main_view.join("top.txt");
    let top_view_ino = fs::symlink_metadata(&top_view).unwrap().ino();
    let out = env.run(&["materialize", "--tree", "main", "--dry-run"]);
    let stdout = assert_success(&out, "materialize dry-run");
    assert!(
        stdout.contains(
            "materialize dry_run=true linked=1 unchanged=5 unlinked=1 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert!(!main_view.join("dry.txt").exists());
    assert_eq!(fs::read(&top_view).unwrap(), b"top materialize");
    assert_eq!(fs::symlink_metadata(&top_view).unwrap().ino(), top_view_ino);

    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize apply dry-run diff");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=1 unchanged=5 unlinked=1 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert_eq!(
        fs::read(main_view.join("dry.txt")).unwrap(),
        b"dry run file"
    );
    assert!(!top_view.exists());

    let out = env.run(&["materialize", "--tree", "does-not-exist"]);
    assert_failure(&out, "materialize missing tree");
    assert!(
        stderr_of(&out).contains("tree not found"),
        "stderr: {}",
        stderr_of(&out)
    );
}

#[test]
fn materialize_all_cleans_deleted_trees_without_following_symlinks() {
    let env = CliEnv::new();
    assert_success(&env.run(&["migrate"]), "deleted-tree migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    db.create_tree("gone").unwrap();
    db.create_tree("linkgone").unwrap();
    create_file_entity(
        &db,
        &env.data_root,
        "main",
        "keep.txt",
        b"keep me",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    create_file_entity(
        &db,
        &env.data_root,
        "gone",
        "sub/file.txt",
        b"gone file",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    let outside_target = env.dir.join("outside-file.txt");
    write_file(&outside_target, b"outside file");
    create_symlink_entity(&db, "gone", "sub/escape", outside_target.to_str().unwrap());
    create_file_entity(
        &db,
        &env.data_root,
        "linkgone",
        "x.txt",
        b"linkgone file",
        0o644,
        "2026-01-01T00:00:00Z",
    );

    let out = env.run(&["materialize"]);
    assert_success(&out, "materialize all initial");
    let views = env.data_root.join("views");
    assert!(views.join("gone/sub/file.txt").is_file());
    assert!(views.join("linkgone/x.txt").is_file());

    // Delete the trees from SQLite (tree_entries cascade) and turn one deleted
    // tree's view into a symlink to an outside directory.
    db.with_raw_connection(|conn| {
        conn.execute_batch(
            "DELETE FROM trees WHERE name = 'gone';
             DELETE FROM trees WHERE name = 'linkgone';",
        )
    })
    .unwrap();
    let outside_dir = env.dir.join("outside-dir");
    fs::create_dir_all(&outside_dir).unwrap();
    let outside_sentinel = outside_dir.join("sentinel.txt");
    write_file(&outside_sentinel, b"outside sentinel");
    let linkgone_view = views.join("linkgone");
    fs::remove_dir_all(&linkgone_view).unwrap();
    symlink(&outside_dir, &linkgone_view).unwrap();

    // Invalid tree names under views/ are left untouched.
    let invalid_view = views.join("BadName");
    fs::create_dir_all(&invalid_view).unwrap();
    write_file(&invalid_view.join("keep.txt"), b"invalid-name sentinel");

    // `--tree main` must only touch main and leave deleted-tree residues.
    let out = env.run(&["materialize", "--tree", "main"]);
    assert_success(&out, "materialize --tree main isolation");
    assert!(views.join("gone/sub/file.txt").exists());
    assert!(fs::symlink_metadata(&linkgone_view)
        .unwrap()
        .file_type()
        .is_symlink());
    assert_eq!(fs::read(&outside_sentinel).unwrap(), b"outside sentinel");

    // Full materialize removes deleted trees, unlinking symlinks instead of
    // following them and skipping invalid names.
    let out = env.run(&["materialize"]);
    let stdout = assert_success(&out, "materialize all cleanup");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=0 unchanged=1 unlinked=3 dirs_created=0 dirs_removed=2 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert!(!views.join("gone").exists());
    assert!(!linkgone_view.exists());
    assert!(views.join("main/keep.txt").is_file());
    assert_eq!(fs::read(&outside_sentinel).unwrap(), b"outside sentinel");
    assert_eq!(fs::read(&outside_target).unwrap(), b"outside file");
    assert!(invalid_view.join("keep.txt").is_file());
}

#[test]
fn materialize_cleans_stale_entry_with_backslash_name() {
    let env = CliEnv::new();
    assert_success(&env.run(&["migrate"]), "backslash cleanup migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    create_file_entity(
        &db,
        &env.data_root,
        "main",
        "keep.txt",
        b"keep content",
        0o644,
        "2026-01-01T00:00:00Z",
    );

    let main_view = env.data_root.join("views/main");
    fs::create_dir_all(&main_view).unwrap();
    // A backslash is invalid in a virtual path, but stale on-disk entries with
    // such names must still be cleaned instead of blocking materialization.
    let stale = main_view.join("bad\\name.txt");
    write_file(&stale, b"stale backslash content");

    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "materialize with stale backslash entry");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=1 unchanged=0 unlinked=1 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert!(!stale.exists(), "stale backslash entry must be removed");
    assert_eq!(
        fs::read(main_view.join("keep.txt")).unwrap(),
        b"keep content"
    );
}

#[test]
fn materialize_rejects_path_traversal_and_symlinked_parents() {
    let env = CliEnv::new();
    assert_success(&env.run(&["migrate"]), "path-safety migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    let tree = db.create_tree("main").unwrap();

    // A traversal entry injected directly into SQLite must be rejected before
    // any projection path is created.
    db.with_raw_connection(|conn| {
        conn.execute_batch(&format!(
            "INSERT INTO tree_entries (tree_id, virtual_path, entity_id, updated_at)
             VALUES ({}, '../escape', NULL, '2026-01-01T00:00:00Z');",
            tree.id
        ))
    })
    .unwrap();
    let views = env.data_root.join("views");
    let out = env.run(&["materialize", "--tree", "main"]);
    assert_failure(&out, "materialize traversal virtual path");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("invalid virtual path") || stderr.contains("materialize"),
        "stderr: {stderr}"
    );
    assert!(!views.join("main").exists());
    assert!(!env.dir.join("escape").exists());

    db.with_raw_connection(|conn| {
        conn.execute_batch("DELETE FROM tree_entries WHERE virtual_path = '../escape';")
    })
    .unwrap();

    // A symlinked parent inside views/{tree} must never be followed.
    create_file_entity(
        &db,
        &env.data_root,
        "main",
        "docs/hello.txt",
        b"hello safety",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    let main_view = views.join("main");
    fs::create_dir_all(&main_view).unwrap();
    let outside_dir = env.dir.join("outside-dir");
    fs::create_dir_all(&outside_dir).unwrap();
    let sentinel = outside_dir.join("sentinel.txt");
    write_file(&sentinel, b"untouched");
    let symlinked_parent = main_view.join("docs");
    symlink(&outside_dir, &symlinked_parent).unwrap();

    let out = env.run(&["materialize", "--tree", "main"]);
    assert_failure(&out, "materialize symlinked parent");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("symlink") || stderr.contains("materialize"),
        "stderr: {stderr}"
    );
    assert!(!outside_dir.join("hello.txt").exists());
    assert_eq!(fs::read(&sentinel).unwrap(), b"untouched");
    assert_eq!(fs::read_link(&symlinked_parent).unwrap(), outside_dir);
}

#[test]
fn materialize_file_expected_fails_closed_on_non_empty_directory() {
    let env = CliEnv::new();
    assert_success(&env.run(&["migrate"]), "file conflict migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    create_file_entity(
        &db,
        &env.data_root,
        "main",
        "blocked",
        b"file-content",
        0o644,
        "2026-01-01T00:00:00Z",
    );

    let blocked = env.data_root.join("views/main/blocked");
    write_file(&blocked.join("sentinel.txt"), b"keep file sentinel");
    write_file(
        &blocked.join("nested/keep.txt"),
        b"keep nested file sentinel",
    );

    let out = env.run(&["materialize", "--tree", "main"]);
    assert_failure(&out, "materialize file over non-empty directory");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("not empty") && stderr.contains("fail-closed"),
        "stderr: {stderr}"
    );
    assert!(fs::symlink_metadata(&blocked).unwrap().file_type().is_dir());
    assert_eq!(
        fs::read(blocked.join("sentinel.txt")).unwrap(),
        b"keep file sentinel"
    );
    assert_eq!(
        fs::read(blocked.join("nested/keep.txt")).unwrap(),
        b"keep nested file sentinel"
    );
}

#[test]
fn materialize_symlink_expected_fails_closed_on_non_empty_directory() {
    let env = CliEnv::new();
    assert_success(&env.run(&["migrate"]), "symlink conflict migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    create_symlink_entity(&db, "main", "blocked", "target.txt");

    let blocked = env.data_root.join("views/main/blocked");
    write_file(&blocked.join("sentinel.txt"), b"keep file sentinel");
    write_file(
        &blocked.join("nested/keep.txt"),
        b"keep nested file sentinel",
    );

    let out = env.run(&["materialize", "--tree", "main"]);
    assert_failure(&out, "materialize symlink over non-empty directory");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("not empty") && stderr.contains("fail-closed"),
        "stderr: {stderr}"
    );
    assert!(fs::symlink_metadata(&blocked).unwrap().file_type().is_dir());
    assert_eq!(
        fs::read(blocked.join("sentinel.txt")).unwrap(),
        b"keep file sentinel"
    );
    assert_eq!(
        fs::read(blocked.join("nested/keep.txt")).unwrap(),
        b"keep nested file sentinel"
    );
}

#[test]
fn materialize_replaces_regular_file_with_directory_containing_child() {
    let env = CliEnv::new();
    assert_success(&env.run(&["migrate"]), "file-to-dir migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    create_file_entity(
        &db,
        &env.data_root,
        "main",
        "docs",
        b"old docs file",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    db.remove_tree_entry("main", "docs").unwrap();
    let (_, _, readme_blob) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "docs/readme.txt",
        b"readme content",
        0o644,
        "2026-01-02T00:00:00Z",
    );

    let main_view = env.data_root.join("views/main");
    let docs_view = main_view.join("docs");
    write_file(&docs_view, b"on-disk file content");
    let docs_before = fs::symlink_metadata(&docs_view).unwrap();
    assert!(docs_before.file_type().is_file());

    let expected_stats =
        "linked=1 unchanged=0 unlinked=0 dirs_created=1 dirs_removed=0 symlinks_updated=0";
    let out = env.run(&["materialize", "--tree", "main", "--dry-run"]);
    let stdout = assert_success(&out, "file-to-dir dry-run");
    assert!(
        stdout.contains(&format!("materialize dry_run=true {expected_stats}")),
        "stdout: {stdout}"
    );
    let docs_after_dry = fs::symlink_metadata(&docs_view).unwrap();
    assert!(docs_after_dry.file_type().is_file());
    assert_eq!(docs_after_dry.ino(), docs_before.ino());
    assert_eq!(fs::read(&docs_view).unwrap(), b"on-disk file content");
    assert!(!docs_view.join("readme.txt").exists());

    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "file-to-dir apply");
    assert!(
        stdout.contains(&format!("materialize dry_run=false {expected_stats}")),
        "stdout: {stdout}"
    );
    assert!(fs::symlink_metadata(&docs_view)
        .unwrap()
        .file_type()
        .is_dir());
    let readme_view = docs_view.join("readme.txt");
    assert_eq!(fs::read(&readme_view).unwrap(), b"readme content");
    let readme_meta = fs::symlink_metadata(&readme_view).unwrap();
    let blob_meta = fs::symlink_metadata(&readme_blob).unwrap();
    assert_eq!(readme_meta.dev(), blob_meta.dev());
    assert_eq!(readme_meta.ino(), blob_meta.ino());

    let out = env.run(&["materialize", "--tree", "main"]);
    let stdout = assert_success(&out, "file-to-dir idempotent");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=0 unchanged=2 unlinked=0 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert_eq!(
        fs::symlink_metadata(&readme_view).unwrap().ino(),
        blob_meta.ino()
    );
}

#[test]
fn materialize_fails_closed_on_symlinked_parent_and_preserves_outside_sentinels() {
    let env = CliEnv::new();
    assert_success(&env.run(&["migrate"]), "symlink parent migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    create_file_entity(
        &db,
        &env.data_root,
        "main",
        "docs/keep.txt",
        b"projected",
        0o644,
        "2026-01-01T00:00:00Z",
    );

    let outside = env.dir.join("outside-dir");
    write_file(&outside.join("sentinel.txt"), b"outside file sentinel");
    write_file(
        &outside.join("sentinel-dir/keep.txt"),
        b"outside dir sentinel",
    );
    let main_view = env.data_root.join("views/main");
    fs::create_dir_all(&main_view).unwrap();
    let symlinked_parent = main_view.join("docs");
    symlink(&outside, &symlinked_parent).unwrap();

    let out = env.run(&["materialize", "--tree", "main"]);
    assert_failure(&out, "materialize with symlinked parent");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("symlink") || stderr.contains("fail-closed"),
        "stderr: {stderr}"
    );
    assert!(!outside.join("keep.txt").exists());
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside file sentinel"
    );
    assert_eq!(
        fs::read(outside.join("sentinel-dir/keep.txt")).unwrap(),
        b"outside dir sentinel"
    );
    assert_eq!(fs::read_link(&symlinked_parent).unwrap(), outside);
}

#[test]
fn materialize_all_deleted_tree_cleanup_does_not_follow_symlinked_parent() {
    let env = CliEnv::new();
    assert_success(&env.run(&["migrate"]), "deleted symlink parent migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    db.create_tree("gone").unwrap();
    create_file_entity(
        &db,
        &env.data_root,
        "main",
        "keep.txt",
        b"keep me",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    create_file_entity(
        &db,
        &env.data_root,
        "gone",
        "sub/file.txt",
        b"gone file",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    assert_success(&env.run(&["materialize"]), "deleted symlink parent setup");

    db.with_raw_connection(|conn| conn.execute_batch("DELETE FROM trees WHERE name = 'gone';"))
        .unwrap();
    let views = env.data_root.join("views");
    let gone_view = views.join("gone");
    fs::remove_dir_all(gone_view.join("sub")).unwrap();
    let outside = env.dir.join("outside-dir");
    write_file(&outside.join("sentinel.txt"), b"outside file sentinel");
    write_file(
        &outside.join("sentinel-dir/keep.txt"),
        b"outside dir sentinel",
    );
    symlink(&outside, gone_view.join("sub")).unwrap();

    let out = env.run(&["materialize"]);
    assert_success(&out, "deleted tree cleanup with symlinked parent");
    assert!(!gone_view.exists());
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside file sentinel"
    );
    assert_eq!(
        fs::read(outside.join("sentinel-dir/keep.txt")).unwrap(),
        b"outside dir sentinel"
    );
    assert!(outside.join("sentinel-dir").is_dir());
    assert!(views.join("main/keep.txt").is_file());
}

#[test]
fn materialize_all_fails_closed_when_views_root_is_symlink() {
    let env = CliEnv::new();
    assert_success(&env.run(&["migrate"]), "views root symlink migrate");
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    let outside = env.dir.join("outside-views");
    write_file(&outside.join("sentinel.txt"), b"outside file sentinel");
    write_file(
        &outside.join("sentinel-dir/keep.txt"),
        b"outside dir sentinel",
    );
    let views = env.data_root.join("views");
    symlink(&outside, &views).unwrap();

    let out = env.run(&["materialize"]);
    assert_failure(&out, "materialize with symlinked views root");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("symlink") && stderr.contains("views root"),
        "stderr: {stderr}"
    );
    assert_eq!(
        fs::read(outside.join("sentinel.txt")).unwrap(),
        b"outside file sentinel"
    );
    assert_eq!(
        fs::read(outside.join("sentinel-dir/keep.txt")).unwrap(),
        b"outside dir sentinel"
    );
    assert!(fs::symlink_metadata(&views)
        .unwrap()
        .file_type()
        .is_symlink());
}

#[test]
fn gc_materializes_views_before_deleting_blobs() {
    let env = CliEnv::new();
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    let (_, _, active_blob) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "active.txt",
        b"gc active blob",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    let stale_entity_id = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "stale.txt",
        b"gc stale blob",
        0o644,
        "2026-01-01T00:00:00Z",
    )
    .0;
    set_mtime(&active_blob, old_time(120));

    let out = env.run(&["materialize", "--tree", "main"]);
    assert_success(&out, "gc setup materialize");
    let views = env.data_root.join("views/main");
    let stale_view = views.join("stale.txt");
    let active_view = views.join("active.txt");
    let stale_blob = LocalFsBlobStore::new(&env.data_root).unwrap().resolve_path(
        &db.get_entity(&stale_entity_id)
            .unwrap()
            .unwrap()
            .blob_hash
            .unwrap(),
    );
    set_mtime(&stale_blob, old_time(120));
    assert!(stale_view.exists());
    assert_eq!(
        fs::symlink_metadata(&stale_view).unwrap().ino(),
        fs::symlink_metadata(&stale_blob).unwrap().ino()
    );

    // Removing the only tree entry leaves the entity orphaned; with
    // --prune-orphans GC also deletes its blob after cleaning the stale view.
    db.remove_tree_entry("main", "stale.txt").unwrap();
    db.with_raw_connection(|conn| {
        conn.execute_batch(&format!(
            "UPDATE entities SET created_at = '1970-01-01T00:00:00Z' WHERE id = '{}';",
            stale_entity_id
        ))
    })
    .unwrap();
    let stale_rel = format!(
        "blobs/{}",
        db.get_entity(&stale_entity_id)
            .unwrap()
            .unwrap()
            .blob_hash
            .unwrap()
            .blob_rel_path()
            .display()
    );

    let out = env.run(&[
        "gc",
        "--prune-orphans",
        "--orphan-grace-secs",
        "0",
        "--grace-secs",
        "0",
    ]);
    let stdout = assert_success(&out, "gc with pre-materialize");
    assert!(
        stdout.contains(
            "materialize dry_run=false linked=0 unchanged=1 unlinked=1 dirs_created=0 dirs_removed=0 symlinks_updated=0"
        ),
        "stdout: {stdout}"
    );
    assert!(stdout.contains("pruned=1"), "stdout: {stdout}");
    assert!(
        stdout.contains(&format!("deleted: {stale_rel}")),
        "stdout: {stdout}"
    );
    assert!(!stale_view.exists(), "stale views hardlink must be removed");
    assert!(!stale_blob.exists(), "orphan blob must be deleted");
    assert!(active_view.is_file());
    assert!(active_blob.is_file());
    assert_eq!(
        fs::symlink_metadata(&active_view).unwrap().ino(),
        fs::symlink_metadata(&active_blob).unwrap().ino()
    );
}

#[test]
fn gc_aborts_when_pre_materialize_fails() {
    let env = CliEnv::new();
    let db = MetaDb::open(&env.sqlite_path).unwrap();
    db.create_tree("main").unwrap();
    db.create_tree("broken").unwrap();
    let (_, _, active_blob) = create_file_entity(
        &db,
        &env.data_root,
        "main",
        "active.txt",
        b"gc failure active",
        0o644,
        "2026-01-01T00:00:00Z",
    );
    set_mtime(&active_blob, old_time(120));

    let (orphan_hash, orphan_blob) = write_blob_file(&env.data_root, b"gc failure orphan");
    db.record_blob(&orphan_hash, b"gc failure orphan".len() as u64)
        .unwrap();
    set_mtime(&orphan_blob, old_time(120));
    let old_at = Utc::now() - ChronoDuration::seconds(3600);
    let meta = file_meta(0o644, "2026-01-01T00:00:00Z");
    db.create_entity_at(
        NewEntityInput::from_meta(EntityKind::File, &meta, Some(orphan_hash)).unwrap(),
        old_at,
    )
    .unwrap();

    let views = env.data_root.join("views");
    fs::create_dir_all(&views).unwrap();
    let outside = env.dir.join("outside-view");
    fs::create_dir_all(&outside).unwrap();
    let sentinel = outside.join("sentinel.txt");
    write_file(&sentinel, b"outside untouched");
    symlink(&outside, views.join("broken")).unwrap();

    let out = env.run(&[
        "gc",
        "--prune-orphans",
        "--orphan-grace-secs",
        "0",
        "--grace-secs",
        "0",
    ]);
    assert_failure(&out, "gc pre-materialize failure");
    let stderr = stderr_of(&out);
    assert!(
        stderr.contains("materialize") || stderr.contains("symlink"),
        "stderr: {stderr}"
    );
    assert!(
        orphan_blob.exists(),
        "gc must not delete blobs after materialize failure"
    );
    assert!(active_blob.exists());
    assert_eq!(db.list_orphan_entities().unwrap().len(), 1);
    assert_eq!(fs::read(&sentinel).unwrap(), b"outside untouched");
    assert!(fs::symlink_metadata(views.join("broken"))
        .unwrap()
        .file_type()
        .is_symlink());
    assert!(!views.join("main").exists());
}
