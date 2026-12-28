//! Store session: data_root dirfd `flock` + bidirectional `store_id` binding.

use std::ffi::OsStr;
use std::io::{ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::Path;

use anyhow::{bail, ensure, Context, Result};

use crate::config::AppConfig;
use crate::db::MetaDb;
use crate::fs::{
    create_temp_file_at, flock_fd, open_dir_nofollow, openat_regular_nofollow, renameat, unlinkat,
    BlobStore,
};
use crate::model::{generate_store_id, validate_store_id};

pub const STORE_ID_FILE: &str = ".snowstor-store-id";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    Init,
    Existing,
    ReadOnly,
}

pub struct Store {
    _lock_fd: OwnedFd,
    pub blobs: BlobStore,
    pub db: MetaDb,
    pub store_id: String,
}

impl Store {
    pub fn open(config: &AppConfig, mode: OpenMode) -> Result<Self> {
        Self::open_paths(
            &config.paths.data_root,
            &config.paths.sqlite_path,
            config.ai.embedding_dim,
            mode,
        )
    }

    pub fn open_paths(
        data_root: &Path,
        sqlite_path: &Path,
        embedding_dim: Option<usize>,
        mode: OpenMode,
    ) -> Result<Self> {
        if mode == OpenMode::Init {
            std::fs::create_dir_all(data_root)
                .with_context(|| format!("failed to create data_root {}", data_root.display()))?;
        }
        let lock_fd = open_dir_nofollow(data_root)
            .with_context(|| format!("failed to open data_root {}", data_root.display()))?;
        flock_fd(lock_fd.as_raw_fd(), mode != OpenMode::ReadOnly)
            .with_context(|| format!("failed to lock data_root {}", data_root.display()))?;

        let (blobs, db) = match mode {
            OpenMode::Init => (
                BlobStore::new(data_root)?,
                MetaDb::initialize(sqlite_path, embedding_dim)?,
            ),
            OpenMode::Existing => (
                BlobStore::open_existing(data_root)?,
                MetaDb::open_existing(sqlite_path, embedding_dim)?,
            ),
            OpenMode::ReadOnly => (
                BlobStore::open_existing(data_root)?,
                MetaDb::open_readonly(sqlite_path, embedding_dim)?,
            ),
        };

        let disk_id = read_store_id_file(lock_fd.as_raw_fd())?;
        let db_id = db.get_store_id()?;
        let store_id = resolve_store_id(&lock_fd, &db, disk_id, db_id, mode)?;

        Ok(Self {
            _lock_fd: lock_fd,
            blobs,
            db,
            store_id,
        })
    }
}

fn read_store_id_file(dir_fd: RawFd) -> Result<Option<String>> {
    let name = OsStr::new(STORE_ID_FILE);
    let mut file = match openat_regular_nofollow(dir_fd, name) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err).with_context(|| format!("failed to open {STORE_ID_FILE}")),
    };
    let mut raw = String::new();
    file.read_to_string(&mut raw)
        .with_context(|| format!("failed to read {STORE_ID_FILE}"))?;
    let id = raw.trim();
    validate_store_id(id).with_context(|| format!("invalid {STORE_ID_FILE}"))?;
    Ok(Some(id.to_owned()))
}

fn write_store_id_file(dir_fd: RawFd, store_id: &str) -> Result<()> {
    let (mut file, tmp_name) = create_temp_file_at(dir_fd, "store-id", 0o644)
        .with_context(|| format!("failed to create temp file for {STORE_ID_FILE}"))?;
    let target = OsStr::new(STORE_ID_FILE);
    let outcome = (|| -> Result<()> {
        file.write_all(store_id.as_bytes())?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        renameat(dir_fd, tmp_name.as_os_str(), dir_fd, target)?;
        Ok(())
    })();
    if outcome.is_err() {
        let _ = unlinkat(dir_fd, tmp_name.as_os_str(), false);
    }
    outcome
}

fn resolve_store_id(
    lock_fd: &OwnedFd,
    db: &MetaDb,
    disk_id: Option<String>,
    db_id: Option<String>,
    mode: OpenMode,
) -> Result<String> {
    let dir_fd = lock_fd.as_raw_fd();
    match (disk_id, db_id) {
        (Some(disk_id), Some(db_id)) => {
            ensure!(
                disk_id == db_id,
                "store identity mismatch: data_root has {disk_id}, sqlite has {db_id}"
            );
            Ok(disk_id)
        }
        (None, None) => {
            if mode != OpenMode::Init {
                bail!("store not initialized (missing store_id); run 'snow migrate' first");
            }
            let id = generate_store_id();
            validate_store_id(&id)?;
            write_store_id_file(dir_fd, &id)?;
            if let Err(err) = db.set_store_id(&id) {
                let _ = unlinkat(dir_fd, OsStr::new(STORE_ID_FILE), false);
                return Err(err).context("failed to persist store_id in sqlite; rolled back");
            }
            Ok(id)
        }
        (Some(_), None) => bail!(
            "store identity mismatch: data_root has {STORE_ID_FILE} but sqlite has no store_id"
        ),
        (None, Some(_)) => bail!(
            "store identity mismatch: sqlite has store_id but data_root is missing {STORE_ID_FILE}"
        ),
    }
}
