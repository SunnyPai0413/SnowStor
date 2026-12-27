//! Incremental hardlink projection of SQLite trees into `<data_root>/views/`.
use std::ffi::OsStr;
use std::fs;
use std::io::ErrorKind as EK;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Result};

use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore};
use crate::model::validate_tree_name;

mod apply;
mod cleanup;
mod plan;

use apply::*;
use plan::*;

pub const VIEWS_DIR: &str = "views";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MaterializeReport {
    pub linked: usize,
    pub unchanged: usize,
    pub unlinked: usize,
    pub dirs_created: usize,
    pub dirs_removed: usize,
    pub symlinks_updated: usize,
}
impl MaterializeReport {
    pub fn merge(&mut self, other: &Self) {
        self.linked += other.linked;
        self.unchanged += other.unchanged;
        self.unlinked += other.unlinked;
        self.dirs_created += other.dirs_created;
        self.dirs_removed += other.dirs_removed;
        self.symlinks_updated += other.symlinks_updated;
    }
}

pub fn materialize(
    db: &MetaDb,
    store: &BlobStore,
    tree: Option<&str>,
    dry_run: bool,
) -> Result<MaterializeReport> {
    match tree {
        Some(name) => materialize_tree(db, store, name, dry_run),
        None => materialize_all(db, store, dry_run),
    }
}

pub fn materialize_tree(
    db: &MetaDb,
    store: &BlobStore,
    tree: &str,
    dry_run: bool,
) -> Result<MaterializeReport> {
    validate_tree_name(tree).map_err(|e| anyhow!("invalid tree name {tree:?}: {e}"))?;
    if db.get_tree_by_name(tree)?.is_none() {
        bail!("tree not found: {tree}");
    }
    let views_root = ensure_views_root(store, dry_run)?;
    sync_tree(db, store, &views_root, tree, dry_run)
}

pub fn materialize_all(db: &MetaDb, store: &BlobStore, dry_run: bool) -> Result<MaterializeReport> {
    let trees = db.list_trees()?;
    let views_root = ensure_views_root(store, dry_run)?;
    let mut report = MaterializeReport::default();
    for tree in &trees {
        report.merge(&sync_tree(db, store, &views_root, &tree.name, dry_run)?);
    }
    report.merge(&cleanup::cleanup_deleted_trees(db, &views_root, dry_run)?);
    Ok(report)
}

fn ensure_views_root(store: &BlobStore, dry_run: bool) -> Result<PathBuf> {
    let data_root = store.data_root();
    let blobs_root = store.blobs_root();
    let views_root = data_root.join(VIEWS_DIR);
    let bm = match fs::symlink_metadata(&blobs_root) {
        Ok(bm) => bm,
        Err(e) if e.kind() == EK::NotFound && dry_run => return Ok(views_root),
        Err(e) => return Err(e.into()),
    };
    if bm.file_type().is_symlink() || !bm.file_type().is_dir() {
        bail!(
            "blob root {} must be a real directory (symlinks are not followed)",
            blobs_root.display()
        );
    }
    let blobs_dev = bm.dev();
    match fs::symlink_metadata(&views_root) {
        Ok(m) => {
            if m.file_type().is_symlink() {
                bail!(
                    "views root {} is a symlink; refusing to follow it",
                    views_root.display()
                );
            }
            if !m.file_type().is_dir() {
                bail!(
                    "views root {} exists and is not a directory",
                    views_root.display()
                );
            }
            sfs::ensure_same_fs(blobs_dev, m.dev())?;
        }
        Err(e) if e.kind() == EK::NotFound => {
            let dm = fs::metadata(data_root)?;
            sfs::ensure_same_fs(blobs_dev, dm.dev())?;
            if !dry_run {
                match fs::create_dir(&views_root) {
                    Ok(()) => {}
                    Err(e) if e.kind() == EK::AlreadyExists => {}
                    Err(e) => return Err(e.into()),
                }
                let m = fs::symlink_metadata(&views_root)?;
                if m.file_type().is_symlink() || !m.file_type().is_dir() {
                    bail!(
                        "views root {} must be a real directory (symlinks are not followed)",
                        views_root.display()
                    );
                }
                sfs::ensure_same_fs(blobs_dev, m.dev())?;
            }
        }
        Err(e) => return Err(e.into()),
    }
    Ok(views_root)
}

fn open_tree_fd(views_root: &Path, tree: &str, tree_root: &Path) -> Result<OwnedFd> {
    let views_fd = match sfs::open_dir_nofollow(views_root) {
        Ok(fd) => fd,
        Err(e) if sfs::is_no_follow_error(&e) => {
            bail!(
                "views root {} is a symlink or non-directory; refusing to follow it",
                views_root.display()
            )
        }
        Err(e) => return Err(e.into()),
    };
    let name = OsStr::new(tree);
    match sfs::openat_dir_nofollow(views_fd.as_raw_fd(), name) {
        Ok(fd) => Ok(fd),
        Err(e) if e.kind() == EK::NotFound => {
            match sfs::mkdirat(views_fd.as_raw_fd(), name, 0o755) {
                Ok(()) => {}
                Err(e) if e.kind() == EK::AlreadyExists => {}
                Err(e) => return Err(e.into()),
            }
            match sfs::openat_dir_nofollow(views_fd.as_raw_fd(), name) {
                Ok(fd) => Ok(fd),
                Err(e) if sfs::is_no_follow_error(&e) => {
                    bail!(
                        "view tree path {} is a symlink or non-directory",
                        tree_root.display()
                    )
                }
                Err(e) => Err(e.into()),
            }
        }
        Err(e) if sfs::is_no_follow_error(&e) => {
            bail!(
                "view tree path {} is a symlink or non-directory",
                tree_root.display()
            )
        }
        Err(e) => Err(e.into()),
    }
}

fn sync_tree(
    db: &MetaDb,
    store: &BlobStore,
    views_root: &Path,
    tree: &str,
    dry_run: bool,
) -> Result<MaterializeReport> {
    validate_tree_name(tree).map_err(|e| anyhow!("invalid tree name {tree:?}: {e}"))?;
    let tree_root = views_root.join(tree);
    ensure_within_tree(views_root, &tree_root)?;
    let expected = build_expected(db, store, tree)?;
    let (disk, non_empty) = scan_tree_root(views_root, tree)?;
    let blobs_root = store.blobs_root();
    for path in expected.keys() {
        ensure_parent_chain_safe_on_disk(path, &expected, &disk)?;
    }
    for (path, kind) in &expected {
        if let Some(e) = disk.get(path) {
            if e.kind == DiskKind::Dir
                && !matches!(kind, ExpectedKind::Dir)
                && non_empty.contains(path)
            {
                bail!("cannot materialize a non-directory at view path {path}: existing directory is not empty (fail-closed)");
            }
        }
    }
    let needs_blobs = expected
        .values()
        .any(|k| matches!(k, ExpectedKind::File { .. }));
    let blobs_fd = if needs_blobs {
        Some(sfs::open_dir_nofollow(&blobs_root)?)
    } else {
        None
    };
    let tree_fd = if dry_run {
        None
    } else {
        Some(open_tree_fd(views_root, tree, &tree_root)?)
    };
    let mut report = MaterializeReport::default();
    let mut dirs: Vec<&String> = expected
        .iter()
        .filter_map(|(p, k)| matches!(k, ExpectedKind::Dir).then_some(p))
        .collect();
    dirs.sort_by(|a, b| path_depth(a).cmp(&path_depth(b)).then_with(|| a.cmp(b)));
    for path in dirs {
        let target = tree_root.join(path);
        ensure_within_tree(&tree_root, &target)?;
        if matches!(disk.get(path), Some(e) if e.kind == DiskKind::Dir) {
            report.unchanged += 1;
        } else {
            report.dirs_created += 1;
        }
        if let Some(tree_fd) = &tree_fd {
            let (parent_fd, leaf) =
                open_parent_dir_fd(tree_fd.as_raw_fd(), &tree_root, path, true)?
                    .ok_or_else(|| anyhow!("missing parent directory while projecting {path}"))?;
            ensure_directory_at(parent_fd.as_raw_fd(), &leaf, &target)?;
        }
    }
    let mut leaves: Vec<(&String, &ExpectedKind)> = expected
        .iter()
        .filter(|(_, k)| !matches!(k, ExpectedKind::Dir))
        .collect();
    leaves.sort_by(|a, b| a.0.cmp(b.0));
    for (path, kind) in leaves {
        let target = tree_root.join(path);
        ensure_within_tree(&tree_root, &target)?;
        match kind {
            ExpectedKind::File { blob_path } => {
                let bfd = blobs_fd
                    .as_ref()
                    .ok_or_else(|| anyhow!("missing blobs fd"))?;
                let blob = open_blob_entry(bfd.as_raw_fd(), &blobs_root, blob_path)?;
                if disk.get(path).is_some_and(|e| {
                    e.kind == DiskKind::File && e.dev == blob.dev && e.ino == blob.ino
                }) {
                    report.unchanged += 1;
                    continue;
                }
                report.linked += 1;
                let Some(tree_fd) = &tree_fd else {
                    continue;
                };
                let (parent_fd, leaf) =
                    open_parent_dir_fd(tree_fd.as_raw_fd(), &tree_root, path, true)?.ok_or_else(
                        || anyhow!("missing parent directory while projecting {path}"),
                    )?;
                let parent_raw = parent_fd.as_raw_fd();
                match sfs::fstatat_nofollow(parent_raw, &leaf) {
                    Ok(st) => {
                        if sfs::mode_is_file(&st) && st.st_dev == blob.dev && st.st_ino == blob.ino
                        {
                            continue;
                        }
                        if sfs::mode_is_dir(&st) {
                            clear_view_directory(parent_raw, &leaf, "file", path)?;
                        }
                    }
                    Err(e) if e.kind() == EK::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                let temp = create_temp_hardlink_at(&blob, parent_raw, &tree_root, path)?;
                match sfs::fstatat_nofollow(parent_raw, &temp) {
                    Ok(st)
                        if sfs::mode_is_file(&st)
                            && st.st_dev == blob.dev
                            && st.st_ino == blob.ino => {}
                    Ok(_) => {
                        let _ = sfs::unlinkat(parent_raw, &temp, false);
                        bail!(
                            "refusing to materialize file at {path}: temporary hardlink mismatch"
                        );
                    }
                    Err(e) => {
                        let _ = sfs::unlinkat(parent_raw, &temp, false);
                        return Err(e.into());
                    }
                }
                if let Err(e) = sfs::renameat(parent_raw, &temp, parent_raw, &leaf) {
                    let _ = sfs::unlinkat(parent_raw, &temp, false);
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::EISDIR) | Some(libc::ENOTEMPTY) | Some(libc::EEXIST)
                    ) {
                        bail!("cannot materialize file at {path}: existing directory is not empty (fail-closed)");
                    }
                    return Err(e.into());
                }
            }
            ExpectedKind::Symlink {
                target: link_target,
            } => {
                if disk.get(path).is_some_and(|e| {
                    e.kind == DiskKind::Symlink
                        && e.target.as_deref() == Some(OsStr::new(link_target))
                }) {
                    report.unchanged += 1;
                    continue;
                }
                report.symlinks_updated += 1;
                let Some(tree_fd) = &tree_fd else {
                    continue;
                };
                let (parent_fd, leaf) =
                    open_parent_dir_fd(tree_fd.as_raw_fd(), &tree_root, path, true)?.ok_or_else(
                        || anyhow!("missing parent directory while projecting {path}"),
                    )?;
                let parent_raw = parent_fd.as_raw_fd();
                match sfs::fstatat_nofollow(parent_raw, &leaf) {
                    Ok(st) => {
                        if sfs::mode_is_symlink(&st) {
                            let current = sfs::readlinkat(parent_raw, &leaf)?;
                            if current.as_os_str() == OsStr::new(link_target) {
                                continue;
                            }
                        }
                        if sfs::mode_is_dir(&st) {
                            clear_view_directory(parent_raw, &leaf, "symlink", path)?;
                        }
                    }
                    Err(e) if e.kind() == EK::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                let temp = create_temp_symlink_at(link_target, parent_raw, path)?;
                if let Err(e) = sfs::renameat(parent_raw, &temp, parent_raw, &leaf) {
                    let _ = sfs::unlinkat(parent_raw, &temp, false);
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::EISDIR) | Some(libc::ENOTEMPTY) | Some(libc::EEXIST)
                    ) {
                        bail!("cannot materialize symlink at {path}: existing directory is not empty (fail-closed)");
                    }
                    return Err(e.into());
                }
            }
            ExpectedKind::Dir => unreachable!(),
        }
    }
    for (path, entry) in &disk {
        if expected.contains_key(path) || entry.kind == DiskKind::Dir {
            continue;
        }
        report.unlinked += 1;
        let Some(tree_fd) = &tree_fd else {
            continue;
        };
        let Some((parent_fd, leaf)) =
            open_parent_dir_fd(tree_fd.as_raw_fd(), &tree_root, path, false)?
        else {
            continue;
        };
        let target = tree_root.join(path);
        ensure_within_tree(&tree_root, &target)?;
        match sfs::fstatat_nofollow(parent_fd.as_raw_fd(), &leaf) {
            Ok(st) if sfs::mode_is_dir(&st) => {
                bail!(
                    "refusing to unlink stale view entry {}: path is now a directory",
                    target.display()
                )
            }
            Ok(_) => {}
            Err(e) if e.kind() == EK::NotFound => continue,
            Err(e) => return Err(e.into()),
        }
        match sfs::unlinkat(parent_fd.as_raw_fd(), &leaf, false) {
            Ok(()) => {}
            Err(e) if e.kind() == EK::NotFound => {}
            Err(e) if e.raw_os_error() == Some(libc::EISDIR) => {
                bail!(
                    "refusing to unlink stale view entry {}: path became a directory",
                    target.display()
                )
            }
            Err(e) => return Err(e.into()),
        }
    }
    let mut stale: Vec<&String> = disk
        .iter()
        .filter_map(|(p, e)| (e.kind == DiskKind::Dir && !expected.contains_key(p)).then_some(p))
        .collect();
    stale.sort_by(|a, b| path_depth(b).cmp(&path_depth(a)).then_with(|| b.cmp(a)));
    for path in stale {
        report.dirs_removed += 1;
        let Some(tree_fd) = &tree_fd else {
            continue;
        };
        let target = tree_root.join(path);
        ensure_within_tree(&tree_root, &target)?;
        remove_stale_view_directory(tree_fd.as_raw_fd(), path, &target)?;
    }
    Ok(report)
}
