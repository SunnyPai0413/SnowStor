//! Incremental hardlink projection of SQLite trees into `<data_root>/views/`.
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Result};

use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore};
use crate::model::{validate_tree_name, validate_virtual_path, BlobHash, EntityKind, EntityMeta};

pub const VIEWS_DIR: &str = "views";
const NON_EMPTY_DIR_ERR: &str = "existing directory is not empty (fail-closed)";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MaterializeReport {
    pub linked: usize,
    pub unchanged: usize,
    pub unlinked: usize,
    pub dirs_created: usize,
    pub dirs_removed: usize,
    pub symlinks_updated: usize,
}

pub(crate) enum TreeItem {
    EmptyDir,
    Dir,
    File { hash: BlobHash, meta: EntityMeta },
    Symlink(String),
}

enum DiskEntry {
    Dir,
    File {
        dev: u64,
        ino: u64,
        nlink: libc::nlink_t,
    },
    Symlink(OsString),
    Other,
}

enum LeafTarget<'a> {
    File {
        blob_dir_fd: RawFd,
        blob_name: &'a OsStr,
        dev: u64,
        ino: u64,
    },
    Symlink(&'a str),
}

/// Resolve all entries in `tree` (optionally scoped to `prefix`) using a single
/// SQL `LEFT JOIN` query instead of per-entry `get_entity` lookups.
pub(crate) fn resolve_tree_entries(
    db: &MetaDb,
    tree: &str,
    prefix: Option<&str>,
) -> Result<Vec<(String, TreeItem)>> {
    db.list_resolved_tree_entries(tree, prefix)?
        .into_iter()
        .map(|entry| {
            validate_virtual_path(&entry.virtual_path)
                .map_err(|err| anyhow!("invalid virtual path: {err}"))?;
            let item = match entry.entity {
                None => TreeItem::EmptyDir,
                Some(entity) => match entity.kind {
                    EntityKind::Group => TreeItem::Dir,
                    EntityKind::File => TreeItem::File {
                        hash: entity
                            .blob_hash
                            .ok_or_else(|| anyhow!("file entity {} has no blob_hash", entity.id))?,
                        meta: entity.meta,
                    },
                    EntityKind::Symlink => TreeItem::Symlink(
                        entity
                            .meta
                            .symlink_target
                            .filter(|target| !target.is_empty())
                            .ok_or_else(|| {
                                anyhow!("symlink entity {} has empty target", entity.id)
                            })?,
                    ),
                },
            };
            Ok((entry.virtual_path, item))
        })
        .collect()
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
    validate_tree_name(tree)?;
    ensure!(
        db.get_tree_by_name(tree)?.is_some(),
        "tree not found: {tree}"
    );
    let views_root = ensure_views_root(store, dry_run)?;
    let mut report = MaterializeReport::default();
    sync_tree(db, store, &views_root, tree, dry_run, &mut report)?;
    Ok(report)
}

pub fn materialize_all(db: &MetaDb, store: &BlobStore, dry_run: bool) -> Result<MaterializeReport> {
    let trees = db.list_trees()?;
    let views_root = ensure_views_root(store, dry_run)?;
    let mut report = MaterializeReport::default();
    for tree in &trees {
        sync_tree(db, store, &views_root, &tree.name, dry_run, &mut report)?;
    }

    let active_tree_names: BTreeSet<&str> = trees.iter().map(|tree| tree.name.as_str()).collect();
    if let Some(views_fd) = map_nofollow_io(sfs::open_dir_nofollow(&views_root), true)? {
        let views_raw_fd = views_fd.as_raw_fd();
        for entry_name in sfs::read_dir_names(views_raw_fd)? {
            let Some(tree_name) = entry_name.to_str() else {
                continue;
            };
            if validate_tree_name(tree_name).is_err() || active_tree_names.contains(tree_name) {
                continue;
            }
            let Some(stat) =
                map_nofollow_io(sfs::fstatat_nofollow(views_raw_fd, &entry_name), true)?
            else {
                continue;
            };
            if sfs::mode_is_symlink(&stat) {
                report.unlinked += 1;
                if !dry_run {
                    let _ = sfs::unlinkat(views_raw_fd, &entry_name, false);
                }
            } else if sfs::mode_is_dir(&stat) {
                cleanup_deleted_dir(views_raw_fd, &entry_name, dry_run, &mut report)?;
            }
        }
    }
    Ok(report)
}

fn ensure_views_root(store: &BlobStore, dry_run: bool) -> Result<PathBuf> {
    let data_root = store.data_root();
    let blobs_root = store.blobs_root();
    let views_root = data_root.join(VIEWS_DIR);

    let blobs_meta = match fs::symlink_metadata(&blobs_root) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound && dry_run => return Ok(views_root),
        Err(err) => return Err(err.into()),
    };
    ensure!(
        !blobs_meta.file_type().is_symlink() && blobs_meta.file_type().is_dir(),
        "blobs root is not a real directory"
    );

    let validate_views_meta = |meta: fs::Metadata| -> Result<()> {
        ensure!(
            !meta.file_type().is_symlink() && meta.file_type().is_dir(),
            "views root is a symlink or non-directory"
        );
        sfs::ensure_same_fs(blobs_meta.dev(), meta.dev())
    };

    match fs::symlink_metadata(&views_root) {
        Ok(meta) => validate_views_meta(meta)?,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            sfs::ensure_same_fs(blobs_meta.dev(), fs::metadata(data_root)?.dev())?;
            if !dry_run {
                let _ = fs::create_dir(&views_root);
                validate_views_meta(fs::symlink_metadata(&views_root)?)?;
            }
        }
        Err(err) => return Err(err.into()),
    }
    Ok(views_root)
}

fn map_nofollow_io<T>(result: std::io::Result<T>, allow_missing: bool) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(err) if allow_missing && err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) if sfs::is_no_follow_error(&err) => {
            bail!("encountered symlink or non-directory while traversing views")
        }
        Err(err) => Err(err.into()),
    }
}

fn open_child_dir(parent_fd: RawFd, name: &OsStr, create: bool) -> Result<Option<OwnedFd>> {
    match sfs::openat_dir_nofollow(parent_fd, name) {
        Ok(child_fd) => Ok(Some(child_fd)),
        Err(err) if err.kind() == ErrorKind::NotFound && create => {
            let _ = sfs::mkdirat(parent_fd, name, 0o755);
            map_nofollow_io(sfs::openat_dir_nofollow(parent_fd, name), false)
        }
        other => map_nofollow_io(other, true),
    }
}

fn open_parent_dir(
    root_fd: RawFd,
    rel_path: &str,
    create_missing: bool,
) -> Result<Option<(OwnedFd, OsString)>> {
    let segments: Vec<&str> = rel_path.split('/').collect();
    ensure!(
        !rel_path.is_empty()
            && !rel_path.contains('\0')
            && segments
                .iter()
                .all(|seg| !seg.is_empty() && *seg != "." && *seg != ".."),
        "invalid virtual path: {rel_path:?}"
    );
    let mut current_fd = sfs::dup_cloexec(root_fd)?;
    for segment in &segments[..segments.len() - 1] {
        let Some(next_fd) =
            open_child_dir(current_fd.as_raw_fd(), OsStr::new(segment), create_missing)?
        else {
            return Ok(None);
        };
        current_fd = next_fd;
    }
    Ok(Some((
        current_fd,
        OsString::from(segments[segments.len() - 1]),
    )))
}

fn walk_disk(dir_fd: RawFd, prefix: &Path, disk: &mut BTreeMap<String, DiskEntry>) -> Result<()> {
    for entry_name in sfs::read_dir_names(dir_fd)? {
        let rel_path = prefix.join(&entry_name);
        let key = rel_path
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 path in views: {}", rel_path.display()))?
            .replace('\\', "/");
        let Some(stat) = map_nofollow_io(sfs::fstatat_nofollow(dir_fd, &entry_name), true)? else {
            continue;
        };
        let disk_entry = if sfs::mode_is_symlink(&stat) {
            DiskEntry::Symlink(sfs::readlinkat(dir_fd, &entry_name)?)
        } else if sfs::mode_is_dir(&stat) {
            if let Some(child_fd) = open_child_dir(dir_fd, &entry_name, false)? {
                walk_disk(child_fd.as_raw_fd(), &rel_path, disk)?;
            }
            DiskEntry::Dir
        } else if sfs::mode_is_file(&stat) {
            DiskEntry::File {
                dev: stat.st_dev,
                ino: stat.st_ino,
                nlink: stat.st_nlink,
            }
        } else {
            DiskEntry::Other
        };
        disk.insert(key, disk_entry);
    }
    Ok(())
}

fn path_depth(path: &str) -> usize {
    path.split('/').count()
}

fn sync_tree(
    db: &MetaDb,
    store: &BlobStore,
    views_root: &Path,
    tree: &str,
    dry_run: bool,
    report: &mut MaterializeReport,
) -> Result<()> {
    let mut expected: BTreeMap<String, TreeItem> = BTreeMap::new();
    for (virtual_path, item) in resolve_tree_entries(db, tree, None)? {
        let is_dir = matches!(item, TreeItem::Dir | TreeItem::EmptyDir);
        if let Some(previous) = expected.get(&virtual_path) {
            ensure!(
                is_dir && matches!(previous, TreeItem::Dir),
                "conflicting tree entry at {virtual_path}"
            );
        }
        let mut ancestor = virtual_path.as_str();
        while let Some(slash_idx) = ancestor.rfind('/') {
            ancestor = &ancestor[..slash_idx];
            ensure!(
                matches!(expected.get(ancestor), None | Some(TreeItem::Dir)),
                "expected directory parent at {ancestor}"
            );
            expected
                .entry(ancestor.to_string())
                .or_insert(TreeItem::Dir);
        }
        expected.insert(virtual_path, if is_dir { TreeItem::Dir } else { item });
    }

    let views_fd = map_nofollow_io(sfs::open_dir_nofollow(views_root), dry_run)?;
    let mut disk = BTreeMap::new();
    if let Some(views_dir) = &views_fd {
        if let Some(existing_tree_fd) =
            open_child_dir(views_dir.as_raw_fd(), OsStr::new(tree), false)?
        {
            walk_disk(existing_tree_fd.as_raw_fd(), Path::new(""), &mut disk)?;
        }
    }

    let is_disk_dir = |path: &str| matches!(disk.get(path), Some(DiskEntry::Dir));
    for (path, item) in &expected {
        let mut ancestor = path.as_str();
        while let Some(slash_idx) = ancestor.rfind('/') {
            ancestor = &ancestor[..slash_idx];
            if let Some(disk_entry) = disk.get(ancestor) {
                ensure!(
                    !matches!(disk_entry, DiskEntry::Symlink(_)),
                    "parent path {ancestor} is a symlink (fail-closed)"
                );
                ensure!(
                    matches!(disk_entry, DiskEntry::Dir)
                        || matches!(expected.get(ancestor), Some(TreeItem::Dir)),
                    "parent path {ancestor} is not a directory"
                );
            }
        }
        if is_disk_dir(path) && !matches!(item, TreeItem::Dir) {
            let child_prefix = format!("{path}/");
            let has_unmanaged_descendant = disk.iter().any(|(candidate, entry)| {
                candidate.starts_with(&child_prefix)
                    && matches!(
                        entry,
                        DiskEntry::File { nlink: 0..=1, .. } | DiskEntry::Other
                    )
            });
            ensure!(!has_unmanaged_descendant, "{NON_EMPTY_DIR_ERR}");
        }
    }

    let blobs_fd = expected
        .values()
        .any(|item| matches!(item, TreeItem::File { .. }))
        .then(|| sfs::open_dir_nofollow(&store.blobs_root()))
        .transpose()?;
    let tree_fd = (!dry_run)
        .then(|| {
            open_child_dir(
                views_fd
                    .as_ref()
                    .expect("views root exists when not dry-run")
                    .as_raw_fd(),
                OsStr::new(tree),
                true,
            )
        })
        .transpose()?
        .flatten();

    // Phase 1: Remove stale files, symlinks, and subdirectories bottom-up FIRST so
    // any directory being replaced by a file/symlink is emptied before Phase 3.
    let mut stale_entries: Vec<(&String, &DiskEntry)> = disk
        .iter()
        .filter(|(path, _)| !expected.contains_key(*path))
        .collect();
    stale_entries.sort_by(|(left, _), (right, _)| {
        path_depth(right)
            .cmp(&path_depth(left))
            .then_with(|| right.cmp(left))
    });
    for (stale_path, disk_entry) in stale_entries {
        let is_dir = matches!(disk_entry, DiskEntry::Dir);
        if is_dir {
            report.dirs_removed += 1;
        } else {
            report.unlinked += 1;
        }
        if let Some(root_fd) = &tree_fd {
            if let Some((parent_fd, leaf)) =
                open_parent_dir(root_fd.as_raw_fd(), stale_path, false)?
            {
                let parent_raw_fd = parent_fd.as_raw_fd();
                if let Some(stat) =
                    map_nofollow_io(sfs::fstatat_nofollow(parent_raw_fd, &leaf), true)?
                {
                    ensure!(
                        sfs::mode_is_dir(&stat) == is_dir,
                        "stale entry {stale_path} changed type concurrently"
                    );
                    map_nofollow_io(sfs::unlinkat(parent_raw_fd, &leaf, is_dir), true)?;
                }
            }
        }
    }

    // Phase 2: Ensure expected directories exist top-down.
    let mut expected_dirs: Vec<&String> = expected
        .iter()
        .filter_map(|(path, item)| matches!(item, TreeItem::Dir).then_some(path))
        .collect();
    expected_dirs.sort_by(|left, right| {
        path_depth(left)
            .cmp(&path_depth(right))
            .then_with(|| left.cmp(right))
    });
    for dir_path in expected_dirs {
        if is_disk_dir(dir_path) {
            report.unchanged += 1;
        } else {
            report.dirs_created += 1;
        }
        if let Some(root_fd) = &tree_fd {
            let (parent_fd, leaf) = open_parent_dir(root_fd.as_raw_fd(), dir_path, true)?
                .ok_or_else(|| anyhow!("missing parent directory for {dir_path}"))?;
            let parent_raw_fd = parent_fd.as_raw_fd();
            if map_nofollow_io(sfs::fstatat_nofollow(parent_raw_fd, &leaf), true)?
                .is_some_and(|stat| !sfs::mode_is_dir(&stat))
            {
                let _ = sfs::unlinkat(parent_raw_fd, &leaf, false);
            }
            let _ = sfs::mkdirat(parent_raw_fd, &leaf, 0o755);
            ensure!(
                sfs::mode_is_dir(&sfs::fstatat_nofollow(parent_raw_fd, &leaf)?),
                "path {dir_path} is not a directory after mkdirat"
            );
        }
    }

    // Phase 3: Link files and create/update symlinks.
    for (virtual_path, item) in &expected {
        match item {
            TreeItem::File { hash, .. } => {
                let blob_rel = hash.blob_rel_path();
                let (blob_parent_fd, blob_name) = open_parent_dir(
                    blobs_fd.as_ref().expect("blobs dir opened").as_raw_fd(),
                    blob_rel.to_str().expect("blob path is ASCII"),
                    false,
                )?
                .ok_or_else(|| anyhow!("missing blob directory for {hash}"))?;
                let blob_stat = sfs::fstatat_nofollow(blob_parent_fd.as_raw_fd(), &blob_name)?;
                ensure!(
                    sfs::mode_is_file(&blob_stat),
                    "blob {hash} is not a regular file"
                );
                let already_linked = matches!(
                    disk.get(virtual_path),
                    Some(DiskEntry::File { dev, ino, .. })
                        if *dev == blob_stat.st_dev && *ino == blob_stat.st_ino
                );
                if already_linked {
                    report.unchanged += 1;
                } else {
                    report.linked += 1;
                    if let Some(root_fd) = &tree_fd {
                        replace_leaf(
                            root_fd.as_raw_fd(),
                            virtual_path,
                            LeafTarget::File {
                                blob_dir_fd: blob_parent_fd.as_raw_fd(),
                                blob_name: &blob_name,
                                dev: blob_stat.st_dev,
                                ino: blob_stat.st_ino,
                            },
                        )?;
                    }
                }
            }
            TreeItem::Symlink(link_target) => {
                let already_matches = matches!(
                    disk.get(virtual_path),
                    Some(DiskEntry::Symlink(current))
                        if current.as_os_str() == OsStr::new(link_target)
                );
                if already_matches {
                    report.unchanged += 1;
                } else {
                    report.symlinks_updated += 1;
                    if let Some(root_fd) = &tree_fd {
                        replace_leaf(
                            root_fd.as_raw_fd(),
                            virtual_path,
                            LeafTarget::Symlink(link_target),
                        )?;
                    }
                }
            }
            TreeItem::Dir | TreeItem::EmptyDir => {}
        }
    }
    Ok(())
}

fn is_dir_busy_error(err: &std::io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(libc::EISDIR | libc::ENOTEMPTY | libc::EEXIST)
    )
}

fn replace_leaf(tree_fd: RawFd, rel_path: &str, target: LeafTarget<'_>) -> Result<()> {
    let (parent_fd, leaf) = open_parent_dir(tree_fd, rel_path, true)?
        .ok_or_else(|| anyhow!("missing parent directory for {rel_path}"))?;
    let parent_raw_fd = parent_fd.as_raw_fd();

    if let Some(stat) = map_nofollow_io(sfs::fstatat_nofollow(parent_raw_fd, &leaf), true)? {
        let already_matches = match target {
            LeafTarget::File { dev, ino, .. } => {
                sfs::mode_is_file(&stat) && stat.st_dev == dev && stat.st_ino == ino
            }
            LeafTarget::Symlink(expected_target) => {
                sfs::mode_is_symlink(&stat)
                    && sfs::readlinkat(parent_raw_fd, &leaf)?.as_os_str()
                        == OsStr::new(expected_target)
            }
        };
        if already_matches {
            return Ok(());
        }
        if sfs::mode_is_dir(&stat) {
            if let Err(err) = sfs::unlinkat(parent_raw_fd, &leaf, true) {
                ensure!(!is_dir_busy_error(&err), "{NON_EMPTY_DIR_ERR}");
                if err.kind() != ErrorKind::NotFound && !sfs::is_no_follow_error(&err) {
                    return Err(err.into());
                }
            }
        }
    }

    let temp_name = sfs::unique_temp_name("tmp");
    let create_res = match target {
        LeafTarget::File {
            blob_dir_fd,
            blob_name,
            ..
        } => sfs::hardlinkat(blob_dir_fd, blob_name, parent_raw_fd, &temp_name),
        LeafTarget::Symlink(link_target) => {
            sfs::symlinkat(OsStr::new(link_target), parent_raw_fd, &temp_name)
        }
    };
    if let Err(err) = create_res {
        ensure!(
            err.raw_os_error() != Some(libc::EXDEV),
            "cannot hardlink across filesystems (EXDEV)"
        );
        return Err(err.into());
    }
    if let Err(err) = sfs::renameat(parent_raw_fd, &temp_name, parent_raw_fd, &leaf) {
        let _ = sfs::unlinkat(parent_raw_fd, &temp_name, false);
        ensure!(!is_dir_busy_error(&err), "{NON_EMPTY_DIR_ERR}");
        return Err(err.into());
    }
    Ok(())
}

fn cleanup_deleted_dir(
    parent_fd: RawFd,
    dir_name: &OsStr,
    dry_run: bool,
    report: &mut MaterializeReport,
) -> Result<()> {
    let Some(dir_fd) = open_child_dir(parent_fd, dir_name, false)? else {
        return Ok(());
    };
    let dir_raw_fd = dir_fd.as_raw_fd();
    for child_name in sfs::read_dir_names(dir_raw_fd)? {
        let Some(stat) = map_nofollow_io(sfs::fstatat_nofollow(dir_raw_fd, &child_name), true)?
        else {
            continue;
        };
        if sfs::mode_is_dir(&stat) {
            cleanup_deleted_dir(dir_raw_fd, &child_name, dry_run, report)?;
        } else {
            report.unlinked += 1;
            if !dry_run {
                map_nofollow_io(sfs::unlinkat(dir_raw_fd, &child_name, false), true)?;
            }
        }
    }
    report.dirs_removed += 1;
    if !dry_run {
        drop(dir_fd);
        map_nofollow_io(sfs::unlinkat(parent_fd, dir_name, true), true)?;
    }
    Ok(())
}
