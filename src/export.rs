//! Atomic one-shot export of a tree to a brand-new destination directory.
use std::collections::VecDeque;
use std::ffi::{CString, OsStr, OsString};
use std::fs::{self, File};
use std::io::ErrorKind;
use std::marker::PhantomData;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Result};
use chrono::DateTime;

use crate::db::{MetaDb, TreeItem, TreePlan};
use crate::fs::{self as sfs, BlobStore, IngestMethod};
use crate::model::{validate_tree_name, validate_virtual_path, BlobHash, EntityMeta};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExportReport {
    pub files_exported: usize,
    pub reflinked: usize,
    pub copied: usize,
    pub symlinks_exported: usize,
    pub dirs_created: usize,
}

fn enqueue_segs(queue: &mut VecDeque<Option<OsString>>, path: &Path, front: bool) {
    let iter = path.components().filter_map(|c| match c {
        Component::ParentDir => Some(None),
        Component::Normal(n) => Some(Some(n.to_os_string())),
        _ => None,
    });
    if front {
        for item in iter.rev() {
            queue.push_front(item);
        }
    } else {
        queue.extend(iter);
    }
}

/// Resolve symlinks (including dangling ones) component-by-component.
fn resolve_path(path: &Path) -> Result<PathBuf> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut queue = VecDeque::new();
    enqueue_segs(&mut queue, &abs, false);
    let mut cur = PathBuf::from("/");
    let mut hops = 0usize;
    while let Some(seg) = queue.pop_front() {
        let Some(name) = seg else {
            cur.pop();
            continue;
        };
        let candidate = cur.join(&name);
        match fs::symlink_metadata(&candidate) {
            Ok(m) if m.file_type().is_symlink() => {
                hops += 1;
                ensure!(
                    hops <= 40,
                    "too many symlink levels resolving {}",
                    path.display()
                );
                let target = fs::read_link(&candidate)?;
                if target.is_absolute() {
                    cur = PathBuf::from("/");
                }
                enqueue_segs(&mut queue, &target, true);
            }
            Ok(_) => cur.push(name),
            Err(e) if e.kind() == ErrorKind::NotFound => cur.push(name),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(cur)
}

fn split_dest(dest: &Path) -> Result<(&Path, &OsStr)> {
    let name = dest
        .file_name()
        .ok_or_else(|| anyhow!("invalid export destination: {}", dest.display()))?;
    let b = name.as_bytes();
    ensure!(
        !b.is_empty() && b != b"." && b != b".." && !b.contains(&0),
        "invalid export destination name: {}",
        dest.display()
    );
    let parent = match dest.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    Ok((parent, name))
}

fn ensure_not_managed(resolved_dest: &Path, store: &BlobStore) -> Result<()> {
    let views = store.data_root().join("views");
    let regions: [(&Path, &str); 4] = [
        (store.blobs_root(), "the blob store"),
        (store.staging_root(), "the staging area"),
        (views.as_path(), "the views area"),
        (store.data_root(), "the managed data root"),
    ];
    for (region, label) in regions {
        let r = resolve_path(region)?;
        if resolved_dest.starts_with(&r) || r.starts_with(resolved_dest) {
            bail!(
                "refusing to export into {label}: {}",
                resolved_dest.display()
            );
        }
    }
    Ok(())
}

fn build_export_plan(
    tree_name: &str,
    prefix: Option<&str>,
    plan: TreePlan,
) -> Result<Vec<(String, TreeItem)>> {
    let Some(prefix) = prefix else {
        return Ok(plan.entries.into_iter().collect());
    };
    ensure!(
        !plan.entries.is_empty(),
        "virtual path not found in {tree_name}: {prefix}"
    );
    let with_slash = format!("{prefix}/");
    let mut out = Vec::new();
    for (vpath, item) in plan.entries {
        if vpath == prefix {
            if matches!(item, TreeItem::File { .. } | TreeItem::Symlink(_)) {
                let leaf = prefix.rsplit('/').next().unwrap_or(prefix);
                return Ok(vec![(leaf.to_string(), item)]);
            }
            continue;
        }
        if let Some(rel) = vpath.strip_prefix(&with_slash) {
            if !rel.is_empty() {
                out.push((rel.to_string(), item));
            }
        }
    }
    Ok(out)
}

fn preflight_blobs(store: &BlobStore, plan: &[(String, TreeItem)]) -> Result<()> {
    for (_, item) in plan {
        let TreeItem::File { hash, .. } = item else {
            continue;
        };
        let st = store.stat_blob(hash).map_err(|e| {
            if e.kind() == ErrorKind::NotFound {
                anyhow!("blob not found: {hash}")
            } else {
                anyhow!("failed to stat blob {hash}: {e}")
            }
        })?;
        ensure!(sfs::mode_is_file(&st), "blob {hash} is not a regular file");
    }
    Ok(())
}

struct StagingDirGuard<'a> {
    parent_fd: RawFd,
    name: OsString,
    armed: bool,
    _parent: PhantomData<&'a OwnedFd>,
}

impl<'a> StagingDirGuard<'a> {
    fn new(parent: &'a OwnedFd, name: OsString) -> Self {
        Self {
            parent_fd: parent.as_raw_fd(),
            name,
            armed: true,
            _parent: PhantomData,
        }
    }
    fn name(&self) -> &OsStr {
        &self.name
    }
    fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for StagingDirGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = sfs::remove_dir_tree_nofollow(self.parent_fd, &self.name);
        }
    }
}

fn create_staging_dir(parent_fd: RawFd) -> Result<OsString> {
    for _ in 0..16 {
        let name = sfs::unique_temp_name("export");
        match sfs::mkdirat(parent_fd, &name, 0o700) {
            Ok(()) => return Ok(name),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
    bail!("failed to allocate unique export staging directory")
}

fn rel_components(rel: &str) -> Result<Vec<&str>> {
    let parts: Vec<&str> = rel.split('/').collect();
    ensure!(
        parts
            .iter()
            .all(|p| !p.is_empty() && *p != "." && *p != ".."),
        "invalid export relative path: {rel:?}"
    );
    Ok(parts)
}

fn open_rel_parent(staging_fd: RawFd, parts: &[&str]) -> Result<(OwnedFd, String)> {
    let (leaf, parents) = parts
        .split_last()
        .ok_or_else(|| anyhow!("empty export relative path"))?;
    let parent = sfs::open_or_create_dir_chain(staging_fd, parents, 0o755)?;
    Ok((parent, (*leaf).to_string()))
}

fn export_file(
    store: &BlobStore,
    staging_fd: RawFd,
    rel: &str,
    hash: &BlobHash,
    meta: &EntityMeta,
    report: &mut ExportReport,
) -> Result<()> {
    let parts = rel_components(rel)?;
    let (parent_fd, leaf) = open_rel_parent(staging_fd, &parts)?;
    let blob = store.open_blob(hash)?;
    let c_leaf =
        CString::new(leaf.as_str()).map_err(|_| anyhow!("invalid export filename: {leaf:?}"))?;
    let flags = libc::O_CREAT | libc::O_EXCL | libc::O_RDWR | libc::O_NOFOLLOW | libc::O_CLOEXEC;
    let fd = unsafe { libc::openat(parent_fd.as_raw_fd(), c_leaf.as_ptr(), flags, 0o600) };
    if fd < 0 {
        bail!(
            "failed to create export file {rel}: {}",
            std::io::Error::last_os_error()
        );
    }
    let dst = unsafe { File::from_raw_fd(fd) };
    match sfs::copy_or_clone_fd(&blob, &dst)? {
        IngestMethod::Reflink => report.reflinked += 1,
        _ => report.copied += 1,
    }
    sfs::fchmod_fd(dst.as_raw_fd(), meta.mode & 0o0777)?;
    if let Ok(parsed) = DateTime::parse_from_rfc3339(&meta.mtime) {
        sfs::futimens_fd(
            dst.as_raw_fd(),
            parsed.timestamp(),
            i64::from(parsed.timestamp_subsec_nanos()),
        )?;
    }
    report.files_exported += 1;
    Ok(())
}

fn export_symlink(
    staging_fd: RawFd,
    rel: &str,
    target: &str,
    report: &mut ExportReport,
) -> Result<()> {
    let parts = rel_components(rel)?;
    let (parent_fd, leaf) = open_rel_parent(staging_fd, &parts)?;
    sfs::symlinkat(OsStr::new(target), parent_fd.as_raw_fd(), OsStr::new(&leaf))?;
    report.symlinks_exported += 1;
    Ok(())
}

pub fn export_tree(
    db: &MetaDb,
    store: &BlobStore,
    tree_name: &str,
    virtual_path: Option<&str>,
    dest: &Path,
) -> Result<ExportReport> {
    validate_tree_name(tree_name)?;
    let prefix = match virtual_path {
        Some(v) => {
            validate_virtual_path(v)?;
            Some(v)
        }
        None => None,
    };
    let (parent_path, dest_name) = split_dest(dest)?;
    ensure_not_managed(&resolve_path(parent_path)?.join(dest_name), store)?;
    let plan = db.load_tree_plan(tree_name, prefix)?;
    let plan = build_export_plan(tree_name, prefix, plan)?;
    preflight_blobs(store, &plan)?;

    fs::create_dir_all(parent_path)?;
    let parent_fd = sfs::open_dir_nofollow(parent_path).map_err(|e| {
        anyhow!(
            "failed to open export parent directory {}: {e}",
            parent_path.display()
        )
    })?;
    let real_parent = fs::read_link(format!("/proc/self/fd/{}", parent_fd.as_raw_fd()))?;
    ensure_not_managed(&real_parent.join(dest_name), store)?;
    match sfs::fstatat_nofollow(parent_fd.as_raw_fd(), dest_name) {
        Ok(_) => bail!("export destination already exists: {}", dest.display()),
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }

    let mut guard = StagingDirGuard::new(&parent_fd, create_staging_dir(parent_fd.as_raw_fd())?);
    let staging_fd = sfs::openat_dir_nofollow(parent_fd.as_raw_fd(), guard.name())?;
    let mut report = ExportReport::default();
    for (rel, item) in &plan {
        if matches!(item, TreeItem::Dir | TreeItem::EmptyDir) {
            let parts = rel_components(rel)?;
            sfs::open_or_create_dir_chain(staging_fd.as_raw_fd(), &parts, 0o755)?;
            report.dirs_created += 1;
        }
    }
    for (rel, item) in &plan {
        if let TreeItem::File { hash, meta } = item {
            export_file(store, staging_fd.as_raw_fd(), rel, hash, meta, &mut report)?;
        }
    }
    for (rel, item) in &plan {
        if let TreeItem::Symlink(target) = item {
            export_symlink(staging_fd.as_raw_fd(), rel, target, &mut report)?;
        }
    }
    sfs::fchmod_fd(staging_fd.as_raw_fd(), 0o755)?;
    sfs::renameat2_noreplace(
        parent_fd.as_raw_fd(),
        guard.name(),
        parent_fd.as_raw_fd(),
        dest_name,
    )
    .map_err(|e| anyhow!("failed to publish export to {}: {e}", dest.display()))?;
    guard.disarm();
    Ok(report)
}
