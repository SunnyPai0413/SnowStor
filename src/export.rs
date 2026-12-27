//! Export blobs and trees safely outside the immutable blob store.
use std::collections::VecDeque;
use std::ffi::{CString, OsStr, OsString};
use std::fs::{self, File};
use std::io::ErrorKind as EK;
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Utc};

use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore};
use crate::model::{
    validate_tree_name, validate_virtual_path, BlobHash, EntityKind, EntityMeta, TreeEntryRecord,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExportReport {
    pub files_written: usize,
    pub directories_created: usize,
    pub symlinks_created: usize,
    pub empty_directories_created: usize,
}

enum ResolvedEntry {
    EmptyDir,
    Dir,
    File { hash: BlobHash, meta: EntityMeta },
    Symlink { target: String },
}
struct PlannedEntry {
    relative: String,
    resolved: ResolvedEntry,
}
enum ResolveComp {
    ParentDir,
    Normal(OsString),
}

fn refuse_into_blobs(dest: &Path) -> anyhow::Error {
    anyhow!(
        "refusing to export into the blob store directory: {}",
        dest.display()
    )
}

fn split_dest(path: &Path) -> Result<(&Path, OsString)> {
    let name = path
        .file_name()
        .ok_or_else(|| anyhow!("invalid export destination path: {}", path.display()))?
        .to_os_string();
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    Ok((parent, name))
}
fn push_components(pending: &mut VecDeque<ResolveComp>, path: &Path, front: bool) {
    let mut comps = Vec::new();
    for c in path.components() {
        match c {
            Component::RootDir | Component::Prefix(_) | Component::CurDir => {}
            Component::ParentDir => comps.push(ResolveComp::ParentDir),
            Component::Normal(n) => comps.push(ResolveComp::Normal(n.to_os_string())),
        }
    }
    if front {
        for c in comps.into_iter().rev() {
            pending.push_front(c);
        }
    } else {
        pending.extend(comps);
    }
}

/// Resolve `path` component by component, following symlinks and treating
/// missing components as directories; reject any traversal entering `blobs/`.
fn resolve_outside(path: &Path, blobs: &Path, display: &Path) -> Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut pending = VecDeque::new();
    push_components(&mut pending, &absolute, false);
    let mut resolved = PathBuf::from("/");
    let mut hops = 0usize;
    while let Some(c) = pending.pop_front() {
        match c {
            ResolveComp::ParentDir => {
                resolved.pop();
            }
            ResolveComp::Normal(name) => {
                let candidate = resolved.join(Path::new(&name));
                if candidate.starts_with(blobs) {
                    return Err(refuse_into_blobs(display));
                }
                match fs::symlink_metadata(&candidate) {
                    Ok(m) if m.file_type().is_symlink() => {
                        hops += 1;
                        if hops > 40 {
                            bail!("too many symlink levels resolving export destination");
                        }
                        let link = fs::read_link(&candidate)?;
                        if link.is_absolute() {
                            resolved = PathBuf::from("/");
                        }
                        push_components(&mut pending, &link, true);
                    }
                    Ok(_) => resolved.push(Path::new(&name)),
                    Err(e) if e.kind() == EK::NotFound => resolved.push(Path::new(&name)),
                    Err(e) => return Err(e.into()),
                }
                if resolved.starts_with(blobs) {
                    return Err(refuse_into_blobs(display));
                }
            }
        }
    }
    if resolved.starts_with(blobs) {
        return Err(refuse_into_blobs(display));
    }
    Ok(resolved)
}

struct ExportGuard {
    blobs: PathBuf,
    dest: PathBuf,
}
impl ExportGuard {
    fn new(store: &BlobStore, dest: &Path) -> Result<Self> {
        let blobs = fs::canonicalize(store.blobs_root())?;
        Ok(Self {
            blobs,
            dest: dest.to_path_buf(),
        })
    }
    fn resolve_entry_path(&self, path: &Path) -> Result<(PathBuf, OsString)> {
        let (parent, file_name) = split_dest(path)?;
        let resolved_parent = resolve_outside(parent, &self.blobs, &self.dest)?;
        if resolved_parent.join(&file_name).starts_with(&self.blobs) {
            return Err(refuse_into_blobs(&self.dest));
        }
        Ok((resolved_parent, file_name))
    }
    fn ensure_dir(&self, path: &Path) -> Result<PathBuf> {
        let target = if path.file_name().is_some() {
            let (parent, name) = self.resolve_entry_path(path)?;
            parent.join(name)
        } else {
            resolve_outside(path, &self.blobs, &self.dest)?
        };
        match fs::symlink_metadata(&target) {
            Ok(m) if m.file_type().is_dir() => Ok(target),
            Ok(_) => bail!(
                "destination path exists and is not a directory: {}",
                target.display()
            ),
            Err(e) if e.kind() == EK::NotFound => {
                fs::create_dir_all(&target)?;
                Ok(target)
            }
            Err(e) => Err(e.into()),
        }
    }
    fn prepare_leaf_parent(&self, target: &Path) -> Result<PathBuf> {
        let (parent, file_name) = split_dest(target)?;
        let entry = self.ensure_dir(parent)?.join(file_name);
        if entry.starts_with(&self.blobs) {
            return Err(refuse_into_blobs(&self.dest));
        }
        Ok(entry)
    }
    fn create_symlink_replacing(&self, path: &Path, link_target: &str) -> Result<()> {
        if path.starts_with(&self.blobs) {
            return Err(refuse_into_blobs(&self.dest));
        }
        match fs::symlink_metadata(path) {
            Ok(m) if m.file_type().is_dir() => fs::remove_dir(path)?,
            Ok(_) => fs::remove_file(path)?,
            Err(e) if e.kind() == EK::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        symlink(link_target, path)?;
        Ok(())
    }
}

fn resolve_entry(db: &MetaDb, entry: &TreeEntryRecord) -> Result<ResolvedEntry> {
    let Some(entity_id) = entry.entity_id.as_deref() else {
        return Ok(ResolvedEntry::EmptyDir);
    };
    let entity = db.get_entity(entity_id)?.ok_or_else(|| {
        anyhow!(
            "tree entry {} references missing entity",
            entry.virtual_path
        )
    })?;
    match entity.kind {
        EntityKind::Group => Ok(ResolvedEntry::Dir),
        EntityKind::File => {
            let hash = entity.blob_hash.ok_or_else(|| {
                anyhow!(
                    "file entity {} at {} has no blob_hash",
                    entity.id,
                    entry.virtual_path
                )
            })?;
            Ok(ResolvedEntry::File {
                hash,
                meta: entity.meta,
            })
        }
        EntityKind::Symlink => {
            let target = entity.meta.symlink_target.ok_or_else(|| {
                anyhow!(
                    "symlink entity {} at {} has no symlink_target",
                    entity.id,
                    entry.virtual_path
                )
            })?;
            Ok(ResolvedEntry::Symlink { target })
        }
    }
}

pub async fn export_tree(
    db: &MetaDb,
    store: &BlobStore,
    tree: &str,
    virtual_path: Option<&str>,
    dest: &Path,
) -> Result<ExportReport> {
    validate_tree_name(tree)?;
    if db.get_tree_by_name(tree)?.is_none() {
        bail!("tree not found: {tree}");
    }
    let prefix = match virtual_path {
        Some(p) if !p.is_empty() => {
            validate_virtual_path(p)?;
            Some(p.to_string())
        }
        _ => None,
    };
    let entries = db.list_tree_entries_with_prefix(tree, prefix.as_deref())?;
    if let Some(prefix) = &prefix {
        if entries.is_empty() {
            bail!("virtual path not found in tree {tree}: {prefix}");
        }
    }
    let guard = ExportGuard::new(store, dest)?;
    if let Some(prefix) = &prefix {
        if let Some(exact) = entries.iter().find(|e| e.virtual_path == *prefix) {
            let resolved = resolve_entry(db, exact)?;
            if matches!(
                resolved,
                ResolvedEntry::File { .. } | ResolvedEntry::Symlink { .. }
            ) {
                let name = prefix.rsplit('/').next().unwrap_or(prefix.as_str());
                guard.resolve_entry_path(&dest.join(name))?;
                let resolved_dest = guard.ensure_dir(dest)?;
                let mut report = ExportReport::default();
                export_leaf(
                    store,
                    &guard,
                    &resolved_dest.join(name),
                    &resolved,
                    &mut report,
                )
                .await?;
                return Ok(report);
            }
        }
    }
    let mut planned: Vec<PlannedEntry> = Vec::new();
    for entry in &entries {
        let relative = match &prefix {
            None => entry.virtual_path.clone(),
            Some(prefix) => {
                if entry.virtual_path == *prefix {
                    String::new()
                } else if let Some(rest) = entry.virtual_path.strip_prefix(&format!("{prefix}/")) {
                    rest.to_string()
                } else {
                    continue;
                }
            }
        };
        let resolved = resolve_entry(db, entry)?;
        if !relative.is_empty() {
            planned.push(PlannedEntry { relative, resolved });
        }
    }
    guard.resolve_entry_path(dest)?;
    for plan in &planned {
        guard.resolve_entry_path(&dest.join(plan.relative.as_str()))?;
    }
    let resolved_dest = guard.ensure_dir(dest)?;
    let mut report = ExportReport::default();
    for plan in &planned {
        let target = resolved_dest.join(plan.relative.as_str());
        match &plan.resolved {
            ResolvedEntry::EmptyDir => {
                guard.ensure_dir(&target)?;
                report.empty_directories_created += 1;
                report.directories_created += 1;
            }
            ResolvedEntry::Dir => {
                guard.ensure_dir(&target)?;
                report.directories_created += 1;
            }
            _ => {}
        }
    }
    for plan in &planned {
        if !matches!(
            plan.resolved,
            ResolvedEntry::File { .. } | ResolvedEntry::Symlink { .. }
        ) {
            continue;
        }
        let target = resolved_dest.join(plan.relative.as_str());
        export_leaf(store, &guard, &target, &plan.resolved, &mut report).await?;
    }
    Ok(report)
}

async fn export_leaf(
    store: &BlobStore,
    guard: &ExportGuard,
    target: &Path,
    resolved: &ResolvedEntry,
    report: &mut ExportReport,
) -> Result<()> {
    match resolved {
        ResolvedEntry::File { hash, meta } => {
            let rt = guard.prepare_leaf_parent(target)?;
            store.export_to_path(hash, &rt)?;
            apply_file_metadata(&rt, meta)?;
            report.files_written += 1;
        }
        ResolvedEntry::Symlink { target: link } => {
            let rt = guard.prepare_leaf_parent(target)?;
            guard.create_symlink_replacing(&rt, link)?;
            report.symlinks_created += 1;
        }
        _ => {}
    }
    Ok(())
}

fn apply_file_metadata(path: &Path, meta: &EntityMeta) -> Result<()> {
    fs::set_permissions(path, fs::Permissions::from_mode(meta.mode & 0o7777))?;
    if let Ok(parsed) = DateTime::parse_from_rfc3339(&meta.mtime) {
        set_mtime(path, parsed.with_timezone(&Utc))?;
    }
    Ok(())
}

fn set_mtime(path: &Path, when: DateTime<Utc>) -> Result<()> {
    let c = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| anyhow!("path contains NUL: {}", path.display()))?;
    let ts = libc::timespec {
        tv_sec: when.timestamp() as libc::time_t,
        tv_nsec: when.timestamp_subsec_nanos() as i64,
    };
    let times = [ts, ts];
    if unsafe { libc::utimensat(libc::AT_FDCWD, c.as_ptr(), times.as_ptr(), 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}

fn check_dest_entry(entry: &Path, display: &Path, blobs: &Path, src: &fs::Metadata) -> Result<()> {
    let m = match fs::symlink_metadata(entry) {
        Ok(m) => m,
        Err(e) if e.kind() == EK::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    if m.file_type().is_symlink() {
        let link = fs::read_link(entry)?;
        let parent = match entry.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let target = if link.is_absolute() {
            link.clone()
        } else {
            parent.join(&link)
        };
        match fs::metadata(entry) {
            Ok(followed) => {
                let resolved = resolve_outside(&target, blobs, display)?;
                if resolved.starts_with(blobs) {
                    return Err(refuse_into_blobs(display));
                }
                if followed.dev() == src.dev() && followed.ino() == src.ino() {
                    bail!(
                        "refusing to export blob onto its own source inode: {}",
                        display.display()
                    );
                }
            }
            Err(e) if e.kind() == EK::NotFound => {
                if link.components().any(|c| matches!(c, Component::ParentDir)) {
                    bail!(
                        "refusing to export blob over dangling symlink with '..': {}",
                        display.display()
                    );
                }
                let resolved = resolve_outside(&target, blobs, display)?;
                if resolved.starts_with(blobs) {
                    return Err(refuse_into_blobs(display));
                }
            }
            Err(e) => return Err(e.into()),
        }
    } else if m.dev() == src.dev() && m.ino() == src.ino() {
        bail!(
            "refusing to export blob onto its own source inode: {}",
            display.display()
        );
    }
    Ok(())
}

fn create_temp_export_file(dir_fd: libc::c_int) -> Result<(OsString, File)> {
    for _ in 0..8 {
        let name = sfs::unique_temp_name("export");
        let c = CString::new(name.as_bytes()).map_err(|_| anyhow!("NUL in temp name"))?;
        let fd = unsafe {
            libc::openat(
                dir_fd,
                c.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                0o666 as libc::mode_t,
            )
        };
        if fd >= 0 {
            return Ok((name, unsafe { File::from_raw_fd(fd) }));
        }
        let e = std::io::Error::last_os_error();
        if e.kind() == EK::AlreadyExists {
            continue;
        }
        return Err(e.into());
    }
    bail!("could not allocate a temporary export file")
}

impl BlobStore {
    /// Export a stored blob to `dest`, preferring reflink/copy and refusing any
    /// destination whose parent or final entry resolves into `blobs/`.
    pub fn export_to_path(&self, hash: &BlobHash, dest: impl AsRef<Path>) -> Result<()> {
        let dest = dest.as_ref();
        let source = self.resolve_path(hash);
        let src_meta = match fs::metadata(&source) {
            Ok(m) if m.is_file() => m,
            Ok(_) => bail!(
                "invalid state: blob path is not a regular file: {}",
                source.display()
            ),
            Err(e) if e.kind() == EK::NotFound => bail!("blob not found: {hash}"),
            Err(e) => return Err(e.into()),
        };
        let blobs = fs::canonicalize(self.blobs_root())?;
        let (parent, file_name) = split_dest(dest)?;
        let resolved_parent = resolve_outside(parent, &blobs, dest)?;
        if resolved_parent.join(&file_name).starts_with(&blobs) {
            return Err(refuse_into_blobs(dest));
        }
        let entry_path = resolved_parent.join(&file_name);
        check_dest_entry(&entry_path, dest, &blobs, &src_meta)?;
        if resolve_outside(&entry_path, &blobs, dest)?.starts_with(&blobs) {
            return Err(refuse_into_blobs(dest));
        }
        fs::create_dir_all(&resolved_parent)?;
        let pfd = sfs::open_dir_nofollow(&resolved_parent)?;
        #[cfg(target_os = "linux")]
        if fs::read_link(format!("/proc/self/fd/{}", pfd.as_raw_fd()))?.starts_with(&blobs) {
            return Err(refuse_into_blobs(dest));
        }
        let name = OsStr::new(&file_name);
        if let Ok(st) = sfs::fstatat_nofollow(pfd.as_raw_fd(), name) {
            if sfs::mode_is_file(&st) && st.st_dev == src_meta.dev() && st.st_ino == src_meta.ino()
            {
                bail!(
                    "refusing to export blob onto its own source inode: {}",
                    dest.display()
                );
            }
            if sfs::mode_is_symlink(&st) {
                check_dest_entry(&entry_path, dest, &blobs, &src_meta)?;
            }
        }
        let (temp_name, mut temp_file) = create_temp_export_file(pfd.as_raw_fd())?;
        let res = (|| -> Result<()> {
            sfs::copy_file(&source, &mut temp_file, true)?;
            sfs::renameat(pfd.as_raw_fd(), &temp_name, pfd.as_raw_fd(), name)?;
            Ok(())
        })();
        if res.is_err() {
            let _ = sfs::unlinkat(pfd.as_raw_fd(), &temp_name, false);
        }
        res
    }
}
