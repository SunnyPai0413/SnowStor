//! Dirfd-safe view update primitives used by materialization.
use std::ffi::{OsStr, OsString};
use std::io::ErrorKind as EK;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::Path;

use anyhow::{bail, Result};

use super::plan::AnchoredBlob;
use crate::fs as sfs;

pub(super) fn clear_view_directory(
    parent_fd: RawFd,
    leaf: &OsStr,
    what: &str,
    rel_path: &str,
) -> Result<()> {
    match sfs::unlinkat(parent_fd, leaf, true) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == EK::NotFound => Ok(()),
        Err(e) if matches!(e.raw_os_error(), Some(libc::ENOTEMPTY) | Some(libc::EEXIST)) => {
            bail!("cannot materialize {what} at {rel_path}: existing directory is not empty (fail-closed)")
        }
        Err(e) if sfs::is_no_follow_error(&e) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn remove_stale_view_directory(
    tree_root_fd: RawFd,
    rel_path: &str,
    display: &Path,
) -> Result<()> {
    let mut cur = sfs::dup_cloexec(tree_root_fd)?;
    let segments: Vec<&str> = rel_path.split('/').collect();
    for (index, segment) in segments.iter().enumerate() {
        let name = OsStr::new(segment);
        if index + 1 == segments.len() {
            let st = match sfs::fstatat_nofollow(cur.as_raw_fd(), name) {
                Ok(s) => s,
                Err(e) if e.kind() == EK::NotFound => return Ok(()),
                Err(e) => return Err(e.into()),
            };
            if sfs::mode_is_symlink(&st) {
                bail!(
                    "refusing to remove stale view directory {}: path is now a symlink",
                    display.display()
                );
            }
            if !sfs::mode_is_dir(&st) {
                bail!(
                    "refusing to remove stale view directory {}: not a directory",
                    display.display()
                );
            }
            return match sfs::unlinkat(cur.as_raw_fd(), name, true) {
                Ok(()) => Ok(()),
                Err(e) if e.kind() == EK::NotFound => Ok(()),
                Err(e) if sfs::is_no_follow_error(&e) => {
                    bail!(
                        "refusing to remove stale view directory {}: replaced by symlink",
                        display.display()
                    )
                }
                Err(e) => Err(e.into()),
            };
        }
        cur = match sfs::openat_dir_nofollow(cur.as_raw_fd(), name) {
            Ok(fd) => fd,
            Err(e) if e.kind() == EK::NotFound => return Ok(()),
            Err(e) if sfs::is_no_follow_error(&e) => bail!(
                "refusing to remove stale view directory {}: parent path {} is a symlink",
                display.display(),
                segments[..=index].join("/")
            ),
            Err(e) => return Err(e.into()),
        };
    }
    Ok(())
}

pub(super) fn open_parent_dir_fd(
    tree_root_fd: RawFd,
    tree_root: &Path,
    rel_path: &str,
    create: bool,
) -> Result<Option<(OwnedFd, OsString)>> {
    if rel_path.is_empty() || rel_path.contains('\0') {
        bail!("invalid virtual path: {rel_path:?}");
    }
    let segments: Vec<&str> = rel_path.split('/').collect();
    if segments
        .iter()
        .any(|s| s.is_empty() || *s == "." || *s == "..")
    {
        bail!("invalid virtual path: {rel_path:?}");
    }
    let leaf = segments[segments.len() - 1];
    let mut cur = sfs::dup_cloexec(tree_root_fd)?;
    for (index, segment) in segments[..segments.len() - 1].iter().enumerate() {
        let name = OsStr::new(segment);
        let parent_display = tree_root.join(segments[..=index].join("/"));
        let next = match sfs::openat_dir_nofollow(cur.as_raw_fd(), name) {
            Ok(fd) => fd,
            Err(e) if e.kind() == EK::NotFound && !create => return Ok(None),
            Err(e) if e.kind() == EK::NotFound => {
                match sfs::mkdirat(cur.as_raw_fd(), name, 0o755) {
                    Ok(()) => {}
                    Err(e) if e.kind() == EK::AlreadyExists => {}
                    Err(e) => return Err(e.into()),
                }
                match sfs::openat_dir_nofollow(cur.as_raw_fd(), name) {
                    Ok(fd) => fd,
                    Err(e) if sfs::is_no_follow_error(&e) => bail!(
                        "refusing to project {rel_path}: parent path {} is a symlink or non-directory",
                        parent_display.display()
                    ),
                    Err(e) => return Err(e.into()),
                }
            }
            Err(e) if sfs::is_no_follow_error(&e) => bail!(
                "refusing to project {rel_path}: parent path {} is a symlink or non-directory",
                parent_display.display()
            ),
            Err(e) => return Err(e.into()),
        };
        cur = next;
    }
    Ok(Some((cur, OsString::from(leaf))))
}

pub(super) fn ensure_directory_at(parent_fd: RawFd, leaf: &OsStr, display: &Path) -> Result<()> {
    match sfs::fstatat_nofollow(parent_fd, leaf) {
        Ok(st) if sfs::mode_is_dir(&st) => return Ok(()),
        Ok(_) => match sfs::unlinkat(parent_fd, leaf, false) {
            Ok(()) => {}
            Err(e) if e.kind() == EK::NotFound => return Ok(()),
            Err(e) if matches!(e.raw_os_error(), Some(libc::EISDIR) | Some(libc::EPERM)) => {
                let st = sfs::fstatat_nofollow(parent_fd, leaf)?;
                if sfs::mode_is_dir(&st) {
                    return Ok(());
                }
                bail!(
                    "refusing to replace view path {}: entry changed type",
                    display.display()
                );
            }
            Err(e) => return Err(e.into()),
        },
        Err(e) if e.kind() == EK::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    match sfs::mkdirat(parent_fd, leaf, 0o755) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == EK::AlreadyExists => {
            let st = sfs::fstatat_nofollow(parent_fd, leaf)?;
            if sfs::mode_is_dir(&st) {
                Ok(())
            } else {
                bail!(
                    "refusing to replace view path {}: entry is a symlink or non-directory",
                    display.display()
                )
            }
        }
        Err(e) => Err(e.into()),
    }
}

pub(super) fn ensure_within_tree(tree_root: &Path, target: &Path) -> Result<()> {
    if !target.starts_with(tree_root) {
        bail!(
            "refusing to project path {} outside tree root",
            target.display()
        );
    }
    Ok(())
}
pub(super) fn path_depth(path: &str) -> usize {
    path.split('/').count()
}

pub(super) fn create_temp_hardlink_at(
    blob: &AnchoredBlob,
    parent_fd: RawFd,
    tree_root: &Path,
    rel_path: &str,
) -> Result<OsString> {
    for _ in 0..16 {
        let temp = sfs::unique_temp_name("link");
        match sfs::hardlinkat(
            blob.parent_fd.as_raw_fd(),
            &blob.file_name,
            parent_fd,
            &temp,
        ) {
            Ok(()) => return Ok(temp),
            Err(e) if e.kind() == EK::AlreadyExists => continue,
            Err(e) => {
                if e.raw_os_error() == Some(libc::EXDEV) {
                    bail!(
                        "failed to hardlink {} -> {}: EXDEV (blobs/ and views/ must be on the same filesystem)",
                        blob.path.display(),
                        tree_root.join(rel_path).display()
                    );
                }
                return Err(e.into());
            }
        }
    }
    bail!("failed to allocate temporary hardlink name for {rel_path}")
}

pub(super) fn create_temp_symlink_at(
    link_target: &str,
    parent_fd: RawFd,
    rel_path: &str,
) -> Result<OsString> {
    for _ in 0..16 {
        let temp = sfs::unique_temp_name("symlink");
        match sfs::symlinkat(OsStr::new(link_target), parent_fd, &temp) {
            Ok(()) => return Ok(temp),
            Err(e) if e.kind() == EK::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
    bail!("failed to allocate temporary symlink name for {rel_path}")
}
