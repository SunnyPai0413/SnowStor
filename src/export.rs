//! One-shot export of blobs and trees outside `blobs/` (reflink/copy + metadata).
use std::collections::VecDeque;
use std::ffi::{CString, OsString};
use std::fs::{self, File};
use std::io::ErrorKind as EK;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Result};
use chrono::DateTime;

use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore};
use crate::materialize::{resolve_tree_entries, TreeItem};
use crate::model::{validate_tree_name, BlobHash};

const BLOB_ERR: &str = "refusing to export into the blob store";
const SRC_ERR: &str = "refusing to export blob onto its own source inode";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExportReport {
    pub files_written: usize,
    pub directories_created: usize,
    pub symlinks_created: usize,
    pub empty_directories_created: usize,
}

fn push_comps(q: &mut VecDeque<Option<OsString>>, p: &Path, front: bool) {
    let it = p.components().filter_map(|c| match c {
        Component::ParentDir => Some(None),
        Component::Normal(n) => Some(Some(n.to_os_string())),
        _ => None,
    });
    if front {
        it.rev().for_each(|x| q.push_front(x));
    } else {
        q.extend(it);
    }
}

fn resolve_out(path: &Path, blobs: &Path, follow_last: bool) -> Result<PathBuf> {
    let (target, tail) = if !follow_last && path.file_name().is_some() {
        (
            path.parent()
                .filter(|x| !x.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
            path.file_name(),
        )
    } else {
        (path, None)
    };
    let abs = if target.is_absolute() {
        target.into()
    } else {
        std::env::current_dir()?.join(target)
    };
    let (mut q, mut cur, mut hops) = (VecDeque::new(), PathBuf::from("/"), 0usize);
    push_comps(&mut q, &abs, false);
    while let Some(c) = q.pop_front() {
        let Some(n) = c else {
            cur.pop();
            continue;
        };
        let cand = cur.join(&n);
        ensure!(!cand.starts_with(blobs), "{BLOB_ERR}");
        match fs::symlink_metadata(&cand) {
            Ok(m) if m.file_type().is_symlink() => {
                hops += 1;
                ensure!(hops <= 40, "too many symlinks");
                let link = fs::read_link(&cand)?;
                if link.is_absolute() {
                    cur = PathBuf::from("/");
                }
                push_comps(&mut q, &link, true);
            }
            Ok(_) => cur.push(n),
            Err(e) if e.kind() == EK::NotFound => cur.push(n),
            Err(e) => return Err(e.into()),
        }
    }
    if let Some(n) = tail {
        cur.push(n);
    }
    ensure!(!cur.starts_with(blobs), "{BLOB_ERR}");
    Ok(cur)
}

fn ensure_dir(p: &Path, blobs: &Path) -> Result<PathBuf> {
    let t = resolve_out(p, blobs, false)?;
    match fs::symlink_metadata(&t) {
        Ok(m) if m.file_type().is_dir() => Ok(t),
        Ok(_) => bail!("not a directory: {}", t.display()),
        Err(e) if e.kind() == EK::NotFound => {
            fs::create_dir_all(&t)?;
            Ok(t)
        }
        Err(e) => Err(e.into()),
    }
}

pub async fn export_tree(
    db: &MetaDb,
    store: &BlobStore,
    tree: &str,
    vpath: Option<&str>,
    dest: &Path,
) -> Result<ExportReport> {
    validate_tree_name(tree)?;
    ensure!(
        db.get_tree_by_name(tree)?.is_some(),
        "tree not found: {tree}"
    );
    let pfx = vpath.filter(|p| !p.is_empty());
    let entries = resolve_tree_entries(db, tree, pfx)?;
    if let Some(p) = pfx {
        ensure!(!entries.is_empty(), "virtual path not found in {tree}: {p}");
    }
    let blobs = fs::canonicalize(store.blobs_root())?;
    let mut plan = Vec::new();
    for (vp, item) in entries {
        let rel = match pfx {
            None => vp,
            Some(p) if vp == p => {
                if matches!(item, TreeItem::File { .. } | TreeItem::Symlink(_)) {
                    plan = vec![(p.rsplit('/').next().unwrap_or(p).into(), item)];
                    break;
                }
                continue;
            }
            Some(p) => match vp.strip_prefix(&format!("{p}/")) {
                Some(r) => r.into(),
                None => continue,
            },
        };
        plan.push((rel, item));
    }
    resolve_out(dest, &blobs, false)?;
    for (rel, _) in &plan {
        resolve_out(&dest.join(rel), &blobs, false)?;
    }
    let rd = ensure_dir(dest, &blobs)?;
    let mut rep = ExportReport::default();
    for (rel, item) in &plan {
        let tgt = rd.join(rel);
        match item {
            TreeItem::EmptyDir | TreeItem::Dir => {
                ensure_dir(&tgt, &blobs)?;
                rep.directories_created += 1;
                rep.empty_directories_created += usize::from(matches!(item, TreeItem::EmptyDir));
            }
            TreeItem::File { hash, meta } => {
                store.export_to_path(hash, &tgt)?;
                fs::set_permissions(&tgt, fs::Permissions::from_mode(meta.mode & 0o7777))?;
                if let Ok(dt) = DateTime::parse_from_rfc3339(&meta.mtime) {
                    let c = CString::new(tgt.as_os_str().as_bytes()).map_err(|_| anyhow!("NUL"))?;
                    let ts = libc::timespec {
                        tv_sec: dt.timestamp() as libc::time_t,
                        tv_nsec: dt.timestamp_subsec_nanos() as i64,
                    };
                    ensure!(
                        unsafe {
                            libc::utimensat(libc::AT_FDCWD, c.as_ptr(), [ts, ts].as_ptr(), 0)
                        } == 0,
                        "utimensat"
                    );
                }
                rep.files_written += 1;
            }
            TreeItem::Symlink(link) => {
                let rt = ensure_dir(tgt.parent().unwrap_or(Path::new(".")), &blobs)?
                    .join(tgt.file_name().unwrap());
                if let Ok(m) = fs::symlink_metadata(&rt) {
                    if m.file_type().is_dir() {
                        fs::remove_dir(&rt)?;
                    } else {
                        fs::remove_file(&rt)?;
                    }
                }
                symlink(link, &rt)?;
                rep.symlinks_created += 1;
            }
        }
    }
    Ok(rep)
}

impl BlobStore {
    pub fn export_to_path(&self, hash: &BlobHash, dest: impl AsRef<Path>) -> Result<()> {
        let source = self.resolve_path(hash);
        let src = fs::metadata(&source).map_err(|e| {
            if e.kind() == EK::NotFound {
                anyhow!("blob not found: {hash}")
            } else {
                e.into()
            }
        })?;
        ensure!(src.is_file(), "blob not file");
        let blobs = fs::canonicalize(self.blobs_root())?;
        let entry = resolve_out(dest.as_ref(), &blobs, false)?;
        let (par, fname) = (
            entry.parent().ok_or_else(|| anyhow!("invalid dest"))?,
            entry.file_name().ok_or_else(|| anyhow!("invalid dest"))?,
        );
        if fs::symlink_metadata(&entry).is_ok_and(|m| m.file_type().is_symlink()) {
            let link = fs::read_link(&entry)?;
            let tgt = if link.is_absolute() {
                link.clone()
            } else {
                par.join(&link)
            };
            match fs::metadata(&entry) {
                Ok(f) => {
                    resolve_out(&tgt, &blobs, true)?;
                    ensure!(f.dev() != src.dev() || f.ino() != src.ino(), "{SRC_ERR}");
                }
                Err(e) if e.kind() == EK::NotFound => {
                    ensure!(
                        !link.components().any(|c| matches!(c, Component::ParentDir)),
                        "dangling '..'"
                    );
                    resolve_out(&tgt, &blobs, true)?;
                }
                Err(e) => return Err(e.into()),
            }
        }
        fs::create_dir_all(par)?;
        let pfd = sfs::open_dir_nofollow(par)?;
        let pr = pfd.as_raw_fd();
        #[cfg(target_os = "linux")]
        ensure!(
            !fs::read_link(format!("/proc/self/fd/{pr}"))?.starts_with(&blobs),
            "{BLOB_ERR}"
        );
        if let Ok(st) = sfs::fstatat_nofollow(pr, fname) {
            ensure!(
                !(sfs::mode_is_file(&st) && st.st_dev == src.dev() && st.st_ino == src.ino()),
                "{SRC_ERR}"
            );
        }
        let tmp = sfs::unique_temp_name("exp");
        let c = CString::new(tmp.as_bytes()).map_err(|_| anyhow!("NUL"))?;
        let fl = libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC;
        let fd = unsafe { libc::openat(pr, c.as_ptr(), fl, 0o666) };
        ensure!(fd >= 0, "openat failed");
        let mut tf = unsafe { File::from_raw_fd(fd) };
        let r = sfs::copy_file(&source, &mut tf, true)
            .and_then(|_| Ok(sfs::renameat(pr, &tmp, pr, fname)?));
        if r.is_err() {
            let _ = sfs::unlinkat(pr, &tmp, false);
        }
        r
    }
}
