#![allow(dead_code)]

use std::fs::{self, FileTimes, OpenOptions};
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Output};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use snowstor::{
    BlobHash, BlobStore, EntityKind, EntityMeta, MetaDb, NewEntityInput, OpenMode, SourceConfig,
    SourceMode, Store,
};
use tempfile::TempDir;

pub fn hash_of(bytes: &[u8]) -> BlobHash {
    BlobHash::sha256_from_bytes(bytes)
}

pub fn put_blob(store: &BlobStore, bytes: &[u8]) -> BlobHash {
    let hash = hash_of(bytes);
    store.put_reader(&hash, bytes).unwrap();
    hash
}

pub fn blob_rel(hash: &BlobHash) -> String {
    format!("blobs/{}", hash.blob_rel_path().display())
}

pub fn staging_empty(store: &BlobStore) -> bool {
    fs::read_dir(store.staging_root()).unwrap().next().is_none()
}

pub fn write_file(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, bytes).unwrap();
}

pub fn set_mtime(path: &Path, when: SystemTime) {
    let orig = fs::metadata(path).unwrap().permissions();
    let mut writable = orig.clone();
    writable.set_mode(0o644);
    fs::set_permissions(path, writable).unwrap();
    let file = OpenOptions::new().write(true).open(path).unwrap();
    file.set_times(FileTimes::new().set_modified(when)).unwrap();
    drop(file);
    fs::set_permissions(path, orig).unwrap();
}

pub fn old_time(secs_ago: u64) -> SystemTime {
    SystemTime::now() - Duration::from_secs(secs_ago)
}

pub fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

pub fn ino_of(path: &Path) -> (u64, u64) {
    let m = fs::symlink_metadata(path).unwrap();
    (m.dev(), m.ino())
}

pub fn is_symlink(path: &Path) -> bool {
    fs::symlink_metadata(path)
        .map(|m| m.file_type().is_symlink())
        .unwrap_or(false)
}

pub fn file_meta(mode: u32) -> String {
    EntityMeta {
        mtime: "2026-01-01T00:00:00Z".to_string(),
        mode,
        uid: None,
        gid: None,
        symlink_target: None,
    }
    .to_json()
    .unwrap()
}

pub fn symlink_meta(target: &str) -> String {
    EntityMeta {
        mtime: "2026-01-01T00:00:00Z".to_string(),
        mode: 0o777,
        uid: None,
        gid: None,
        symlink_target: Some(target.to_string()),
    }
    .to_json()
    .unwrap()
}

pub fn error_text<T, E: std::fmt::Display>(result: Result<T, E>) -> String {
    match result {
        Ok(_) => panic!("expected an error"),
        Err(e) => format!("{e:#}"),
    }
}

pub fn assert_err_contains<T, E: std::fmt::Display>(result: Result<T, E>, needle: &str) -> String {
    let msg = error_text(result);
    assert!(msg.contains(needle), "error {msg:?} missing {needle:?}");
    msg
}

pub fn stdout_of(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

pub fn stderr_of(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

pub fn assert_success(out: &Output, ctx: &str) -> String {
    assert!(
        out.status.success(),
        "{ctx} failed: status={:?}\nstdout: {}\nstderr: {}",
        out.status,
        stdout_of(out),
        stderr_of(out)
    );
    stdout_of(out)
}

pub fn assert_failure(out: &Output, ctx: &str) -> String {
    assert!(
        !out.status.success(),
        "{ctx} unexpectedly succeeded\nstdout: {}",
        stdout_of(out)
    );
    stderr_of(out)
}

pub fn source(mode: SourceMode, id: &str, tree: &str, path: &Path, cooldown: u64) -> SourceConfig {
    SourceConfig {
        id: id.to_string(),
        mode,
        tree: tree.to_string(),
        path: path.to_path_buf(),
        source_host: "local".to_string(),
        cooldown_secs: cooldown,
        batch_max_files: 500,
        batch_max_bytes: 128 * 1024 * 1024,
    }
}

pub fn dropzone(id: &str, tree: &str, path: &Path, cooldown: u64) -> SourceConfig {
    source(SourceMode::Dropzone, id, tree, path, cooldown)
}

pub fn mirror(id: &str, tree: &str, path: &Path, cooldown: u64) -> SourceConfig {
    source(SourceMode::Mirror, id, tree, path, cooldown)
}

pub fn sql_exec(db_path: &Path, sql: &str) {
    let conn = rusqlite::Connection::open(db_path).unwrap();
    conn.busy_timeout(Duration::from_millis(5000)).unwrap();
    conn.execute_batch(sql).unwrap();
}

pub fn wait_child_timeout(child: &mut Child, timeout: Duration) -> ExitStatus {
    let start = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if start.elapsed() >= timeout {
            let _ = child.kill();
            let _ = child.wait();
            panic!("child process timed out after {timeout:?}");
        }
        thread::sleep(Duration::from_millis(25));
    }
}

pub fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    loop {
        if cond() {
            return true;
        }
        if start.elapsed() >= timeout {
            return false;
        }
        thread::sleep(Duration::from_millis(25));
    }
}

/// Build a `snow` command with all host `SNOWSTOR_*` environment variables removed
/// so tests are isolated from the caller's environment.
pub fn snow_cmd() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_snow"));
    for (k, _) in std::env::vars_os() {
        if k.to_string_lossy().starts_with("SNOWSTOR_") {
            cmd.env_remove(k);
        }
    }
    cmd
}

pub struct Env {
    _tmp: TempDir,
    root: PathBuf,
    data_root: PathBuf,
    sqlite_path: PathBuf,
    pub db: MetaDb,
    pub store: BlobStore,
}

impl Env {
    pub fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        let data_root = root.join("data");
        let sqlite_path = data_root.join("snowstor.sqlite");
        // Initialize schema v3 + paired store_id, then immediately release the
        // data_root flock so spawned `snow` subprocesses can acquire it.
        let init = Store::open_paths(&data_root, &sqlite_path, None, OpenMode::Init).unwrap();
        drop(init);
        let store = BlobStore::open_existing(&data_root).unwrap();
        let db = MetaDb::open_existing(&sqlite_path, None).unwrap();
        Self {
            _tmp: tmp,
            root,
            data_root,
            sqlite_path,
            db,
            store,
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn data_root(&self) -> &Path {
        &self.data_root
    }

    pub fn sqlite_path(&self) -> &Path {
        &self.sqlite_path
    }

    pub fn source_dir(&self, name: &str) -> PathBuf {
        let path = self.root.join(name);
        fs::create_dir_all(&path).unwrap();
        path
    }

    pub fn view_path(&self, tree: &str, rel: &str) -> PathBuf {
        self.data_root.join("views").join(tree).join(rel)
    }

    pub fn cmd(&self) -> Command {
        let mut cmd = snow_cmd();
        cmd.arg("--data-root")
            .arg(&self.data_root)
            .arg("--sqlite-path")
            .arg(&self.sqlite_path);
        cmd
    }

    pub fn run(&self, args: &[&str]) -> Output {
        let mut cmd = self.cmd();
        cmd.args(args);
        cmd.output().unwrap()
    }

    pub fn ok(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert_success(&out, &format!("snow {:?}", args))
    }

    pub fn fail(&self, args: &[&str]) -> String {
        let out = self.run(args);
        assert_failure(&out, &format!("snow {:?}", args))
    }

    pub fn file_entity(
        &self,
        tree: &str,
        vpath: &str,
        bytes: &[u8],
        mode: u32,
    ) -> (String, BlobHash, PathBuf) {
        if self.db.get_tree_by_name(tree).unwrap().is_none() {
            self.db.create_tree(tree).unwrap();
        }
        let hash = put_blob(&self.store, bytes);
        self.db.ensure_blob(&hash, bytes.len() as u64).unwrap();
        let entity = self
            .db
            .create_entity(
                NewEntityInput::new(EntityKind::File, file_meta(mode)).with_blob_hash(hash.clone()),
            )
            .unwrap();
        self.db
            .mount_tree_entry(tree, vpath, Some(&entity.id))
            .unwrap();
        let blob = self.store.blob_path(&hash);
        (entity.id, hash, blob)
    }

    pub fn group_entity(&self, tree: &str, vpath: &str) -> String {
        if self.db.get_tree_by_name(tree).unwrap().is_none() {
            self.db.create_tree(tree).unwrap();
        }
        let entity = self
            .db
            .create_entity(NewEntityInput::new(EntityKind::Group, file_meta(0o755)))
            .unwrap();
        self.db
            .mount_tree_entry(tree, vpath, Some(&entity.id))
            .unwrap();
        entity.id
    }

    pub fn symlink_entity(&self, tree: &str, vpath: &str, target: &str) -> String {
        if self.db.get_tree_by_name(tree).unwrap().is_none() {
            self.db.create_tree(tree).unwrap();
        }
        let entity = self
            .db
            .create_entity(NewEntityInput::new(
                EntityKind::Symlink,
                symlink_meta(target),
            ))
            .unwrap();
        self.db
            .mount_tree_entry(tree, vpath, Some(&entity.id))
            .unwrap();
        entity.id
    }

    pub fn make_symlink(&self, link: &Path, target: &Path) {
        if let Some(parent) = link.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        symlink(target, link).unwrap();
    }
}
