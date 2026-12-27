//! One-shot export of blobs and trees outside `blobs/` (reflink/copy + atomic fd metadata).
use std::collections::VecDeque;
use std::ffi::{CString, OsString};
use std::fs::{self, File};
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Result};
use chrono::DateTime;

use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore};
use crate::materialize::{resolve_tree_entries, TreeItem};
use crate::model::{validate_tree_name, BlobHash, EntityMeta};

const BLOB_STORE_GUARD_ERR: &str = "refusing to export into the blob store";
const SOURCE_INODE_GUARD_ERR: &str = "refusing to export blob onto its own source inode";
const EXPORT_MODE_MASK: u32 = 0o0777;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExportReport {
    pub files_written: usize,
    pub directories_created: usize,
    pub symlinks_created: usize,
    pub empty_directories_created: usize,
}

fn enqueue_path_components(queue: &mut VecDeque<Option<OsString>>, path: &Path, push_front: bool) {
    let iter = path.components().filter_map(|component| match component {
        Component::ParentDir => Some(None),
        Component::Normal(segment) => Some(Some(segment.to_os_string())),
        _ => None,
    });
    if push_front {
        for item in iter.rev() {
            queue.push_front(item);
        }
    } else {
        queue.extend(iter);
    }
}

fn resolve_outside_blobs(path: &Path, blobs_root: &Path, follow_last: bool) -> Result<PathBuf> {
    let (target, tail) = if !follow_last && path.file_name().is_some() {
        let parent = path
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        (parent, path.file_name())
    } else {
        (path, None)
    };
    let absolute = if target.is_absolute() {
        target.to_path_buf()
    } else {
        std::env::current_dir()?.join(target)
    };

    let mut queue = VecDeque::new();
    enqueue_path_components(&mut queue, &absolute, false);
    let mut current = PathBuf::from("/");
    let mut symlink_hops = 0usize;

    while let Some(component) = queue.pop_front() {
        let Some(segment) = component else {
            current.pop();
            continue;
        };
        let candidate = current.join(&segment);
        ensure!(!candidate.starts_with(blobs_root), "{BLOB_STORE_GUARD_ERR}");
        match fs::symlink_metadata(&candidate) {
            Ok(meta) if meta.file_type().is_symlink() => {
                symlink_hops += 1;
                ensure!(symlink_hops <= 40, "too many symlink levels");
                let link_target = fs::read_link(&candidate)?;
                if link_target.is_absolute() {
                    current = PathBuf::from("/");
                }
                enqueue_path_components(&mut queue, &link_target, true);
            }
            Ok(_) => current.push(segment),
            Err(err) if err.kind() == ErrorKind::NotFound => current.push(segment),
            Err(err) => return Err(err.into()),
        }
    }
    if let Some(leaf) = tail {
        current.push(leaf);
    }
    ensure!(!current.starts_with(blobs_root), "{BLOB_STORE_GUARD_ERR}");
    Ok(current)
}

fn ensure_export_dir(path: &Path, blobs_root: &Path) -> Result<PathBuf> {
    let resolved = resolve_outside_blobs(path, blobs_root, false)?;
    match fs::symlink_metadata(&resolved) {
        Ok(meta) if meta.file_type().is_dir() => Ok(resolved),
        Ok(_) => bail!("not a directory: {}", resolved.display()),
        Err(err) if err.kind() == ErrorKind::NotFound => {
            fs::create_dir_all(&resolved)?;
            Ok(resolved)
        }
        Err(err) => Err(err.into()),
    }
}

pub fn export_tree(
    db: &MetaDb,
    store: &BlobStore,
    tree: &str,
    virtual_path: Option<&str>,
    dest: &Path,
) -> Result<ExportReport> {
    validate_tree_name(tree)?;
    ensure!(
        db.get_tree_by_name(tree)?.is_some(),
        "tree not found: {tree}"
    );
    let prefix = virtual_path.filter(|value| !value.is_empty());
    let entries = resolve_tree_entries(db, tree, prefix)?;
    if let Some(prefix_str) = prefix {
        ensure!(
            !entries.is_empty(),
            "virtual path not found in {tree}: {prefix_str}"
        );
    }

    let blobs_root = fs::canonicalize(store.blobs_root())?;
    let mut plan = Vec::new();
    for (entry_vpath, item) in entries {
        let rel_path = match prefix {
            None => entry_vpath,
            Some(prefix_str) if entry_vpath == prefix_str => {
                if matches!(item, TreeItem::File { .. } | TreeItem::Symlink(_)) {
                    let leaf_name = prefix_str.rsplit('/').next().unwrap_or(prefix_str);
                    plan = vec![(leaf_name.to_string(), item)];
                    break;
                }
                continue;
            }
            Some(prefix_str) => match entry_vpath.strip_prefix(&format!("{prefix_str}/")) {
                Some(relative) => relative.to_string(),
                None => continue,
            },
        };
        plan.push((rel_path, item));
    }

    // Validate every destination path before mutating disk so bad targets leave no partial output.
    resolve_outside_blobs(dest, &blobs_root, false)?;
    for (rel_path, _) in &plan {
        resolve_outside_blobs(&dest.join(rel_path), &blobs_root, false)?;
    }

    let root_dest = ensure_export_dir(dest, &blobs_root)?;
    let mut report = ExportReport::default();
    for (rel_path, item) in &plan {
        let target_path = root_dest.join(rel_path);
        match item {
            TreeItem::EmptyDir | TreeItem::Dir => {
                ensure_export_dir(&target_path, &blobs_root)?;
                report.directories_created += 1;
                if matches!(item, TreeItem::EmptyDir) {
                    report.empty_directories_created += 1;
                }
            }
            TreeItem::File { hash, meta } => {
                store.export_to_path_with_meta(hash, &target_path, Some(meta))?;
                report.files_written += 1;
            }
            TreeItem::Symlink(link_target) => {
                let parent_dir =
                    ensure_export_dir(target_path.parent().unwrap_or(Path::new(".")), &blobs_root)?;
                let resolved_target = parent_dir.join(
                    target_path
                        .file_name()
                        .ok_or_else(|| anyhow!("missing symlink file name"))?,
                );
                if let Ok(meta) = fs::symlink_metadata(&resolved_target) {
                    if meta.file_type().is_dir() {
                        fs::remove_dir(&resolved_target)?;
                    } else {
                        fs::remove_file(&resolved_target)?;
                    }
                }
                symlink(link_target, &resolved_target)?;
                report.symlinks_created += 1;
            }
        }
    }
    Ok(report)
}

fn apply_fd_metadata(file: &File, meta: &EntityMeta) -> Result<()> {
    // Strip setuid/setgid/sticky bits: only restore standard rwx permission bits.
    let safe_mode = meta.mode & EXPORT_MODE_MASK;
    file.set_permissions(fs::Permissions::from_mode(safe_mode))?;
    if let Ok(parsed_mtime) = DateTime::parse_from_rfc3339(&meta.mtime) {
        let ts = libc::timespec {
            tv_sec: parsed_mtime.timestamp() as libc::time_t,
            tv_nsec: parsed_mtime.timestamp_subsec_nanos() as i64,
        };
        let times = [ts, ts];
        ensure!(
            unsafe { libc::futimens(file.as_raw_fd(), times.as_ptr()) } == 0,
            "futimens failed: {}",
            std::io::Error::last_os_error()
        );
    }
    Ok(())
}

impl BlobStore {
    pub fn export_to_path(&self, hash: &BlobHash, dest: impl AsRef<Path>) -> Result<()> {
        self.export_to_path_with_meta(hash, dest.as_ref(), None)
    }

    fn export_to_path_with_meta(
        &self,
        hash: &BlobHash,
        dest: &Path,
        meta: Option<&EntityMeta>,
    ) -> Result<()> {
        let source_path = self.resolve_path(hash);
        let source_meta = fs::metadata(&source_path).map_err(|err| {
            if err.kind() == ErrorKind::NotFound {
                anyhow!("blob not found: {hash}")
            } else {
                err.into()
            }
        })?;
        ensure!(source_meta.is_file(), "blob {hash} is not a regular file");

        let blobs_root = fs::canonicalize(self.blobs_root())?;
        let entry_path = resolve_outside_blobs(dest, &blobs_root, false)?;
        let parent_dir = entry_path
            .parent()
            .ok_or_else(|| anyhow!("invalid export destination"))?;
        let file_name = entry_path
            .file_name()
            .ok_or_else(|| anyhow!("invalid export destination"))?;

        if fs::symlink_metadata(&entry_path).is_ok_and(|md| md.file_type().is_symlink()) {
            let link_target = fs::read_link(&entry_path)?;
            let resolved_link = if link_target.is_absolute() {
                link_target.clone()
            } else {
                parent_dir.join(&link_target)
            };
            match fs::metadata(&entry_path) {
                Ok(target_meta) => {
                    resolve_outside_blobs(&resolved_link, &blobs_root, true)?;
                    ensure!(
                        target_meta.dev() != source_meta.dev()
                            || target_meta.ino() != source_meta.ino(),
                        "{SOURCE_INODE_GUARD_ERR}"
                    );
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    ensure!(
                        !link_target
                            .components()
                            .any(|component| matches!(component, Component::ParentDir)),
                        "refusing to overwrite dangling symlink containing '..'"
                    );
                    resolve_outside_blobs(&resolved_link, &blobs_root, true)?;
                }
                Err(err) => return Err(err.into()),
            }
        }

        fs::create_dir_all(parent_dir)?;
        let parent_fd = sfs::open_dir_nofollow(parent_dir)?;
        let parent_raw_fd = parent_fd.as_raw_fd();
        #[cfg(target_os = "linux")]
        ensure!(
            !fs::read_link(format!("/proc/self/fd/{parent_raw_fd}"))?.starts_with(&blobs_root),
            "{BLOB_STORE_GUARD_ERR}"
        );
        if let Ok(existing_stat) = sfs::fstatat_nofollow(parent_raw_fd, file_name) {
            ensure!(
                !(sfs::mode_is_file(&existing_stat)
                    && existing_stat.st_dev == source_meta.dev()
                    && existing_stat.st_ino == source_meta.ino()),
                "{SOURCE_INODE_GUARD_ERR}"
            );
        }

        let temp_name = sfs::unique_temp_name("exp");
        let temp_cstr = CString::new(temp_name.as_bytes())
            .map_err(|_| anyhow!("temporary filename contains NUL"))?;
        let open_flags =
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        let fd = unsafe { libc::openat(parent_raw_fd, temp_cstr.as_ptr(), open_flags, 0o600) };
        ensure!(fd >= 0, "openat failed creating export temp file");
        let mut temp_file = unsafe { File::from_raw_fd(fd) };

        let result = (|| -> Result<()> {
            sfs::copy_file(&source_path, &mut temp_file, true)?;
            if let Some(entity_meta) = meta {
                apply_fd_metadata(&temp_file, entity_meta)?;
            }
            drop(temp_file);
            sfs::renameat(parent_raw_fd, &temp_name, parent_raw_fd, file_name)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = sfs::unlinkat(parent_raw_fd, &temp_name, false);
        }
        result
    }
}
