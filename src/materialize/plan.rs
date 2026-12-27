//! Expected tree plan and on-disk view scan for incremental materialization.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::{OsStr, OsString};
use std::io::ErrorKind as EK;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Result};

use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore};
use crate::model::{validate_virtual_path, EntityKind, EntityRecord};

pub(super) enum ExpectedKind {
    Dir,
    File { blob_path: PathBuf },
    Symlink { target: String },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DiskKind {
    Dir,
    File,
    Symlink,
    Other,
}
pub(super) struct DiskEntry {
    pub kind: DiskKind,
    pub dev: u64,
    pub ino: u64,
    pub target: Option<OsString>,
}
pub(super) struct AnchoredBlob {
    pub parent_fd: OwnedFd,
    pub file_name: OsString,
    pub dev: u64,
    pub ino: u64,
    pub path: PathBuf,
}

pub(super) fn build_expected(
    db: &MetaDb,
    store: &BlobStore,
    tree: &str,
) -> Result<BTreeMap<String, ExpectedKind>> {
    let entries = db.list_tree_entries(tree)?;
    let mut cache: HashMap<String, EntityRecord> = HashMap::new();
    let mut explicit: Vec<(String, ExpectedKind)> = Vec::with_capacity(entries.len());
    for entry in entries {
        validate_virtual_path(&entry.virtual_path).map_err(|e| {
            anyhow!(
                "invalid virtual path {:?} in tree {tree}: {e}",
                entry.virtual_path
            )
        })?;
        let kind = match entry.entity_id.as_deref() {
            None => ExpectedKind::Dir,
            Some(id) => {
                let entity = match cache.get(id) {
                    Some(e) => e.clone(),
                    None => {
                        let e = db.get_entity(id)?.ok_or_else(|| {
                            anyhow!(
                                "tree entry {} references missing entity {id}",
                                entry.virtual_path
                            )
                        })?;
                        cache.insert(id.to_string(), e.clone());
                        e
                    }
                };
                match entity.kind {
                    EntityKind::Group => ExpectedKind::Dir,
                    EntityKind::File => {
                        let hash = entity.blob_hash.ok_or_else(|| {
                            anyhow!(
                                "file entity {} at {} has no blob_hash",
                                entity.id,
                                entry.virtual_path
                            )
                        })?;
                        ExpectedKind::File {
                            blob_path: store.resolve_path(&hash),
                        }
                    }
                    EntityKind::Symlink => {
                        let target = entity.meta.symlink_target.ok_or_else(|| {
                            anyhow!(
                                "symlink entity {} at {} has no symlink_target",
                                entity.id,
                                entry.virtual_path
                            )
                        })?;
                        if target.is_empty() {
                            bail!(
                                "symlink entity {} at {} has an empty symlink_target",
                                entity.id,
                                entry.virtual_path
                            );
                        }
                        ExpectedKind::Symlink { target }
                    }
                }
            }
        };
        explicit.push((entry.virtual_path, kind));
    }
    let mut expected: BTreeMap<String, ExpectedKind> = BTreeMap::new();
    for (path, kind) in explicit {
        if let Some(existing) = expected.get(&path) {
            if !(matches!(existing, ExpectedKind::Dir) && matches!(kind, ExpectedKind::Dir)) {
                bail!("conflicting tree entries at virtual path {path}");
            }
        }
        expected.insert(path.clone(), kind);
        let segments: Vec<&str> = path.split('/').collect();
        for depth in 1..segments.len() {
            let parent = segments[..depth].join("/");
            match expected.get(&parent) {
                Some(ExpectedKind::Dir) => {}
                Some(_) => bail!("tree entry {path} requires directory parent {parent}"),
                None => {
                    expected.insert(parent, ExpectedKind::Dir);
                }
            }
        }
    }
    Ok(expected)
}

pub(super) fn scan_tree_root(
    views_root: &Path,
    tree: &str,
) -> Result<(BTreeMap<String, DiskEntry>, BTreeSet<String>)> {
    let mut disk = BTreeMap::new();
    let views_fd = match sfs::open_dir_nofollow(views_root) {
        Ok(fd) => fd,
        Err(e) if e.kind() == EK::NotFound => return Ok((disk, BTreeSet::new())),
        Err(e) if sfs::is_no_follow_error(&e) => {
            bail!(
                "views root {} is a symlink or non-directory; refusing to follow it",
                views_root.display()
            )
        }
        Err(e) => return Err(e.into()),
    };
    let tree_root = views_root.join(tree);
    let tree_fd = match sfs::openat_dir_nofollow(views_fd.as_raw_fd(), OsStr::new(tree)) {
        Ok(fd) => fd,
        Err(e) if e.kind() == EK::NotFound => return Ok((disk, BTreeSet::new())),
        Err(e) if sfs::is_no_follow_error(&e) => {
            bail!(
                "view tree path {} is a symlink or non-directory",
                tree_root.display()
            )
        }
        Err(e) => return Err(e.into()),
    };
    walk_disk_at(tree_fd.as_raw_fd(), Path::new(""), &mut disk)?;
    let non_empty = collect_non_empty_parents(&disk);
    Ok((disk, non_empty))
}

fn walk_disk_at(
    dir_fd: RawFd,
    rel_prefix: &Path,
    disk: &mut BTreeMap<String, DiskEntry>,
) -> Result<()> {
    for name in sfs::read_dir_names(dir_fd)? {
        let rel_buf = rel_prefix.join(&name);
        let rel_path = rel_buf
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 path in view: {}", rel_buf.display()))?
            .replace(std::path::MAIN_SEPARATOR, "/");
        let st = match sfs::fstatat_nofollow(dir_fd, &name) {
            Ok(s) => s,
            Err(e) if e.kind() == EK::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        let (kind, target) = if sfs::mode_is_symlink(&st) {
            (DiskKind::Symlink, Some(sfs::readlinkat(dir_fd, &name)?))
        } else if sfs::mode_is_dir(&st) {
            let child = match sfs::openat_dir_nofollow(dir_fd, &name) {
                Ok(fd) => fd,
                Err(e) if e.kind() == EK::NotFound => continue,
                Err(e) if sfs::is_no_follow_error(&e) => {
                    bail!("refusing to traverse view path {}: entry changed to symlink or non-directory", rel_buf.display())
                }
                Err(e) => return Err(e.into()),
            };
            walk_disk_at(child.as_raw_fd(), &rel_buf, disk)?;
            (DiskKind::Dir, None)
        } else if sfs::mode_is_file(&st) {
            (DiskKind::File, None)
        } else {
            (DiskKind::Other, None)
        };
        disk.insert(
            rel_path,
            DiskEntry {
                kind,
                dev: st.st_dev,
                ino: st.st_ino,
                target,
            },
        );
    }
    Ok(())
}

fn collect_non_empty_parents(disk: &BTreeMap<String, DiskEntry>) -> BTreeSet<String> {
    let mut parents = BTreeSet::new();
    for path in disk.keys() {
        let mut cur = path.as_str();
        while let Some(i) = cur.rfind('/') {
            cur = &cur[..i];
            parents.insert(cur.to_string());
        }
    }
    parents
}

pub(super) fn open_blob_entry(
    blobs_root_fd: RawFd,
    blobs_root: &Path,
    blob_path: &Path,
) -> Result<AnchoredBlob> {
    let rel = blob_path
        .strip_prefix(blobs_root)
        .map_err(|_| anyhow!("blob path {} is not under blobs root", blob_path.display()))?;
    let mut comps = Vec::new();
    for c in rel.components() {
        match c {
            std::path::Component::Normal(n) => comps.push(n.to_os_string()),
            _ => bail!(
                "refusing to open blob path {} with unexpected components",
                blob_path.display()
            ),
        }
    }
    let file_name = comps
        .pop()
        .ok_or_else(|| anyhow!("blob path {} has no file name", blob_path.display()))?;
    let mut cur = sfs::dup_cloexec(blobs_root_fd)?;
    for dir in &comps {
        cur = match sfs::openat_dir_nofollow(cur.as_raw_fd(), dir) {
            Ok(fd) => fd,
            Err(e) if sfs::is_no_follow_error(&e) => bail!(
                "refusing to open blob path {}: parent {:?} is a symlink or non-directory",
                blob_path.display(),
                dir.to_string_lossy()
            ),
            Err(e) => return Err(e.into()),
        };
    }
    let st = sfs::fstatat_nofollow(cur.as_raw_fd(), &file_name)?;
    if !sfs::mode_is_file(&st) {
        bail!("blob path {} is not a regular file", blob_path.display());
    }
    Ok(AnchoredBlob {
        parent_fd: cur,
        file_name,
        dev: st.st_dev,
        ino: st.st_ino,
        path: blob_path.to_path_buf(),
    })
}

pub(super) fn ensure_parent_chain_safe_on_disk(
    path: &str,
    expected: &BTreeMap<String, ExpectedKind>,
    disk: &BTreeMap<String, DiskEntry>,
) -> Result<()> {
    let segments: Vec<&str> = path.split('/').collect();
    for depth in 1..segments.len() {
        let parent = segments[..depth].join("/");
        if let Some(e) = disk.get(&parent) {
            match e.kind {
                DiskKind::Dir => {}
                DiskKind::Symlink => bail!(
                    "refusing to materialize {path}: parent path {parent} is a symlink (symlinks are never followed)"
                ),
                DiskKind::File | DiskKind::Other => {
                    if !matches!(expected.get(&parent), Some(ExpectedKind::Dir)) {
                        bail!("refusing to materialize {path}: parent path {parent} is not a directory");
                    }
                }
            }
        }
    }
    Ok(())
}
