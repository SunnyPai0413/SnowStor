//! Cleanup of obsolete tree directories under `<data_root>/views/`.
use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::io::ErrorKind as EK;
use std::os::fd::{AsRawFd, RawFd};
use std::path::Path;

use anyhow::{bail, Result};

use super::*;
use crate::db::MetaDb;
use crate::fs as sfs;
use crate::model::validate_tree_name;

pub(super) fn cleanup_deleted_trees(
    db: &MetaDb,
    views_root: &Path,
    dry_run: bool,
) -> Result<MaterializeReport> {
    let existing: BTreeSet<String> = db.list_trees()?.into_iter().map(|t| t.name).collect();
    let mut report = MaterializeReport::default();
    let views_fd = match sfs::open_dir_nofollow(views_root) {
        Ok(fd) => fd,
        Err(e) if e.kind() == EK::NotFound => return Ok(report),
        Err(e) if matches!(e.raw_os_error(), Some(libc::ELOOP) | Some(libc::ENOTDIR)) => {
            bail!(
                "views root {} is a symlink or non-directory; refusing to clean deleted trees",
                views_root.display()
            )
        }
        Err(e) => return Err(e.into()),
    };
    for name_os in sfs::read_dir_names(views_fd.as_raw_fd())? {
        let Some(name) = name_os.to_str() else {
            continue;
        };
        if validate_tree_name(name).is_err() || existing.contains(name) {
            continue;
        }
        let path = views_root.join(&name_os);
        let st = match sfs::fstatat_nofollow(views_fd.as_raw_fd(), &name_os) {
            Ok(s) => s,
            Err(e) if e.kind() == EK::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if sfs::mode_is_symlink(&st) {
            report.unlinked += 1;
            if !dry_run {
                match sfs::unlinkat(views_fd.as_raw_fd(), &name_os, false) {
                    Ok(()) => {}
                    Err(e) if e.kind() == EK::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        } else if sfs::mode_is_dir(&st) {
            cleanup_deleted_tree_dir_at(
                views_fd.as_raw_fd(),
                &name_os,
                &path,
                dry_run,
                &mut report,
            )?;
        } else {
            tracing::warn!(path = %path.display(), "leaving unexpected non-directory under views/");
        }
    }
    Ok(report)
}

fn cleanup_deleted_tree_dir_at(
    parent_fd: RawFd,
    name: &OsStr,
    display: &Path,
    dry_run: bool,
    report: &mut MaterializeReport,
) -> Result<()> {
    let dir_fd = match sfs::openat_dir_nofollow(parent_fd, name) {
        Ok(fd) => fd,
        Err(e) if e.kind() == EK::NotFound => return Ok(()),
        Err(e) if matches!(e.raw_os_error(), Some(libc::ELOOP) | Some(libc::ENOTDIR)) => {
            bail!(
                "refusing to clean stale view directory {}: path is a symlink or non-directory",
                display.display()
            )
        }
        Err(e) => return Err(e.into()),
    };
    for child in sfs::read_dir_names(dir_fd.as_raw_fd())? {
        let child_display = display.join(&child);
        let st = match sfs::fstatat_nofollow(dir_fd.as_raw_fd(), &child) {
            Ok(s) => s,
            Err(e) if e.kind() == EK::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if sfs::mode_is_dir(&st) {
            cleanup_deleted_tree_dir_at(
                dir_fd.as_raw_fd(),
                &child,
                &child_display,
                dry_run,
                report,
            )?;
        } else {
            report.unlinked += 1;
            if !dry_run {
                match sfs::unlinkat(dir_fd.as_raw_fd(), &child, false) {
                    Ok(()) => {}
                    Err(e) if e.kind() == EK::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
    }
    report.dirs_removed += 1;
    if !dry_run {
        drop(dir_fd);
        match sfs::unlinkat(parent_fd, name, true) {
            Ok(()) => {}
            Err(e) if e.kind() == EK::NotFound => {}
            Err(e) if matches!(e.raw_os_error(), Some(libc::ENOTDIR) | Some(libc::ELOOP)) => {
                bail!("refusing to remove stale view directory {}: replaced by symlink or non-directory", display.display())
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}
