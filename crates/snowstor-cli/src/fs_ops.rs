//! Read-only local export helpers for the SnowStor CLI.
//!
//! `export_tree` resolves a tree (or a subtree rooted at `--virtual-path`)
//! from the authoritative SQLite catalog database, copies each file blob through
//! [`LocalFsBlobStore::export_to_path`] (reflink-first with streaming-copy
//! fallback), restores symlinks from `meta_json.symlink_target` without
//! following them, and recreates empty directories represented by
//! `tree_entries.entity_id = NULL`.
//!
//! Every destination path (including directory and symlink restoration) is
//! resolved component by component with symlinks expanded and checked against
//! the canonical `blobs/` root before anything is created or replaced, so an
//! export can never create, unlink, or overwrite entries inside the immutable
//! blob store — even through a symlinked destination directory or a `--dest`
//! that points into `blobs/`.

use std::collections::VecDeque;
use std::ffi::{CString, OsString};
use std::fs;
use std::io::ErrorKind;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Component, Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Utc};
use snowstor_core::{validate_tree_name, validate_virtual_path, BlobHash, EntityKind, EntityMeta};
use snowstor_db::{MetaDb, TreeEntryRecord};
use snowstor_storage::LocalFsBlobStore;

/// Counters produced by one `snow export` run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExportReport {
    /// Regular files exported.
    pub files_written: usize,
    /// Explicit directory entries created (including empty directories).
    pub directories_created: usize,
    /// Symlinks restored.
    pub symlinks_created: usize,
    /// Empty directories restored from `entity_id = NULL` tree entries.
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

enum ResolveComponent {
    ParentDir,
    Normal(OsString),
}

/// Safety guard that keeps every export mutation outside the canonical
/// `blobs/` root.
struct ExportGuard {
    canonical_blobs_root: PathBuf,
    dest_display: PathBuf,
}

impl ExportGuard {
    fn new(store: &LocalFsBlobStore, dest: &Path) -> Result<Self> {
        let canonical_blobs_root = fs::canonicalize(store.blobs_root()).with_context(|| {
            format!(
                "failed to resolve blob store directory {}",
                store.blobs_root().display()
            )
        })?;
        Ok(Self {
            canonical_blobs_root,
            dest_display: dest.to_path_buf(),
        })
    }

    fn refuse_into_blobs(&self) -> anyhow::Error {
        anyhow!(
            "refusing to export into the blob store directory: {}",
            self.dest_display.display()
        )
    }

    /// Resolve `path` component by component, expanding symlinks (including
    /// dangling intermediate directory symlinks) and treating missing
    /// components as directories that will be created. Rejects any traversal
    /// that enters `blobs/`, even if a later `..` would lexically leave it
    /// again, so validation and creation share identical path semantics.
    fn canonicalize_outside_blobs(&self, path: &Path) -> Result<PathBuf> {
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()?.join(path)
        };

        let mut pending: VecDeque<ResolveComponent> = VecDeque::new();
        for component in absolute.components() {
            match component {
                Component::RootDir | Component::Prefix(_) | Component::CurDir => {}
                Component::ParentDir => pending.push_back(ResolveComponent::ParentDir),
                Component::Normal(name) => {
                    pending.push_back(ResolveComponent::Normal(name.to_os_string()))
                }
            }
        }

        let mut resolved = PathBuf::from("/");
        let mut symlink_hops = 0usize;
        while let Some(component) = pending.pop_front() {
            match component {
                ResolveComponent::ParentDir => {
                    resolved.pop();
                }
                ResolveComponent::Normal(name) => {
                    let candidate = resolved.join(Path::new(&name));
                    if candidate.starts_with(&self.canonical_blobs_root) {
                        return Err(self.refuse_into_blobs());
                    }
                    match fs::symlink_metadata(&candidate) {
                        Ok(meta) if meta.file_type().is_symlink() => {
                            symlink_hops += 1;
                            if symlink_hops > 40 {
                                bail!(
                                    "too many symlink levels while resolving export destination: {}",
                                    self.dest_display.display()
                                );
                            }
                            let link = fs::read_link(&candidate)?;
                            if link.is_absolute() {
                                resolved = PathBuf::from("/");
                            }
                            let mut link_components: Vec<ResolveComponent> = Vec::new();
                            for link_component in link.components() {
                                match link_component {
                                    Component::RootDir
                                    | Component::Prefix(_)
                                    | Component::CurDir => {}
                                    Component::ParentDir => {
                                        link_components.push(ResolveComponent::ParentDir)
                                    }
                                    Component::Normal(link_name) => link_components
                                        .push(ResolveComponent::Normal(link_name.to_os_string())),
                                }
                            }
                            for link_component in link_components.into_iter().rev() {
                                pending.push_front(link_component);
                            }
                        }
                        Ok(_) => resolved.push(Path::new(&name)),
                        Err(err) if err.kind() == ErrorKind::NotFound => {
                            // Treat the missing component as a directory that
                            // will be created and keep walking the rest.
                            resolved.push(Path::new(&name));
                        }
                        Err(err) => {
                            return Err(err).with_context(|| {
                                format!(
                                    "failed to inspect destination path {}",
                                    candidate.display()
                                )
                            })
                        }
                    }
                    if resolved.starts_with(&self.canonical_blobs_root) {
                        return Err(self.refuse_into_blobs());
                    }
                }
            }
        }
        if resolved.starts_with(&self.canonical_blobs_root) {
            return Err(self.refuse_into_blobs());
        }
        Ok(resolved)
    }

    /// Resolve the parent of `path` outside `blobs/` and validate that the
    /// final entry itself is also outside `blobs/` (without following it).
    fn resolve_entry_path(&self, path: &Path) -> Result<(PathBuf, OsString)> {
        let file_name = path
            .file_name()
            .ok_or_else(|| anyhow!("invalid export destination path: {}", path.display()))?
            .to_os_string();
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        let resolved_parent = self.canonicalize_outside_blobs(parent)?;
        if resolved_parent
            .join(&file_name)
            .starts_with(&self.canonical_blobs_root)
        {
            return Err(self.refuse_into_blobs());
        }
        Ok((resolved_parent, file_name))
    }

    fn validate_entry_path(&self, path: &Path) -> Result<()> {
        self.resolve_entry_path(path)?;
        Ok(())
    }

    /// Ensure `path` exists as a directory without ever following a symlink
    /// into `blobs/`. Returns the resolved directory path.
    fn ensure_dir(&self, path: &Path) -> Result<PathBuf> {
        if path.file_name().is_none() {
            let resolved = self.canonicalize_outside_blobs(path)?;
            return match fs::symlink_metadata(&resolved) {
                Ok(meta) if meta.file_type().is_dir() => Ok(resolved),
                Ok(_) => bail!(
                    "destination path exists and is not a directory: {}",
                    resolved.display()
                ),
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    fs::create_dir_all(&resolved).with_context(|| {
                        format!("failed to create directory {}", resolved.display())
                    })?;
                    Ok(resolved)
                }
                Err(err) => Err(err).with_context(|| {
                    format!("failed to stat destination path {}", resolved.display())
                }),
            };
        }

        let (resolved_parent, name) = self.resolve_entry_path(path)?;
        let entry = resolved_parent.join(name);
        match fs::symlink_metadata(&entry) {
            Ok(meta) if meta.file_type().is_dir() => Ok(entry),
            Ok(_) => bail!(
                "destination path exists and is not a directory: {}",
                entry.display()
            ),
            Err(err) if err.kind() == ErrorKind::NotFound => {
                fs::create_dir_all(&entry)
                    .with_context(|| format!("failed to create directory {}", entry.display()))?;
                Ok(entry)
            }
            Err(err) => Err(err)
                .with_context(|| format!("failed to stat destination path {}", entry.display())),
        }
    }

    /// Resolve a leaf destination's parent safely and return the resolved leaf
    /// path outside `blobs/`.
    fn prepare_leaf_parent(&self, target: &Path) -> Result<PathBuf> {
        let file_name = target
            .file_name()
            .ok_or_else(|| anyhow!("invalid export destination path: {}", target.display()))?
            .to_os_string();
        let parent = match target.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        let resolved_parent = self.ensure_dir(parent)?;
        let entry = resolved_parent.join(file_name);
        if entry.starts_with(&self.canonical_blobs_root) {
            return Err(self.refuse_into_blobs());
        }
        Ok(entry)
    }

    /// Replace whatever is at `path` (a resolved path outside `blobs/`) with a
    /// symlink, removing only the entry itself and never following it.
    fn create_symlink_replacing(&self, path: &Path, link_target: &str) -> Result<()> {
        if path.starts_with(&self.canonical_blobs_root) {
            return Err(self.refuse_into_blobs());
        }
        match fs::symlink_metadata(path) {
            Ok(meta) if meta.file_type().is_dir() => {
                fs::remove_dir(path)
                    .with_context(|| format!("failed to replace directory {}", path.display()))?;
            }
            Ok(_) => {
                fs::remove_file(path).with_context(|| {
                    format!("failed to replace existing path {}", path.display())
                })?;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to stat destination path {}", path.display())
                });
            }
        }
        symlink(link_target, path).with_context(|| {
            format!(
                "failed to create symlink {} -> {}",
                path.display(),
                link_target
            )
        })
    }
}

fn resolve_entry(db: &MetaDb, entry: &TreeEntryRecord) -> Result<ResolvedEntry> {
    let Some(entity_id) = entry.entity_id.as_deref() else {
        return Ok(ResolvedEntry::EmptyDir);
    };
    let entity = db.get_entity(entity_id)?.ok_or_else(|| {
        anyhow!(
            "tree entry {} references missing entity {}",
            entry.virtual_path,
            entity_id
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

/// Export a whole tree or a subtree rooted at `virtual_path` into `dest`.
pub async fn export_tree(
    db: &MetaDb,
    store: &LocalFsBlobStore,
    tree: &str,
    virtual_path: Option<&str>,
    dest: &Path,
) -> Result<ExportReport> {
    validate_tree_name(tree)?;
    if db.get_tree_by_name(tree)?.is_none() {
        bail!("tree not found: {tree}");
    }
    let prefix = match virtual_path {
        Some(path) if !path.is_empty() => {
            validate_virtual_path(path)?;
            Some(path.to_string())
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

    // Exporting a single file/symlink selected by --virtual-path places it
    // inside the destination directory under its basename.
    if let Some(prefix) = &prefix {
        if let Some(exact) = entries.iter().find(|entry| entry.virtual_path == *prefix) {
            let resolved = resolve_entry(db, exact)?;
            if matches!(
                resolved,
                ResolvedEntry::File { .. } | ResolvedEntry::Symlink { .. }
            ) {
                let name = prefix.rsplit('/').next().unwrap_or(prefix.as_str());
                guard.validate_entry_path(&dest.join(name))?;
                let resolved_dest = guard.ensure_dir(dest)?;
                let target = resolved_dest.join(name);
                let mut report = ExportReport::default();
                export_leaf(store, &guard, &target, resolved, &mut report).await?;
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
        if relative.is_empty() {
            // The subtree root itself maps to `dest`; children carry the
            // restored structure below it.
            continue;
        }
        planned.push(PlannedEntry { relative, resolved });
    }

    // Validate every destination path (and the destination root itself)
    // before creating anything, so a tree containing an entry under
    // `blobs/...` or routed through a symlink into `blobs/` is rejected
    // without partial writes.
    guard.validate_entry_path(dest)?;
    for plan in &planned {
        guard.validate_entry_path(&dest.join(plan.relative.as_str()))?;
    }

    let resolved_dest = guard.ensure_dir(dest)?;
    let mut report = ExportReport::default();

    // Create all directory entries first so files and symlinks always land in
    // an existing directory.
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
        let target = resolved_dest.join(plan.relative.as_str());
        match &plan.resolved {
            ResolvedEntry::File { .. } | ResolvedEntry::Symlink { .. } => {
                let resolved = match &plan.resolved {
                    ResolvedEntry::File { hash, meta } => ResolvedEntry::File {
                        hash: hash.clone(),
                        meta: meta.clone(),
                    },
                    ResolvedEntry::Symlink { target } => ResolvedEntry::Symlink {
                        target: target.clone(),
                    },
                    _ => continue,
                };
                export_leaf(store, &guard, &target, resolved, &mut report).await?;
            }
            _ => {}
        }
    }

    Ok(report)
}

async fn export_leaf(
    store: &LocalFsBlobStore,
    guard: &ExportGuard,
    target: &Path,
    resolved: ResolvedEntry,
    report: &mut ExportReport,
) -> Result<()> {
    match resolved {
        ResolvedEntry::File { hash, meta } => {
            let resolved_target = guard.prepare_leaf_parent(target)?;
            store
                .export_to_path(&hash, &resolved_target)
                .await
                .with_context(|| {
                    format!(
                        "failed to export blob {hash} to {}",
                        resolved_target.display()
                    )
                })?;
            apply_file_metadata(&resolved_target, &meta)?;
            report.files_written += 1;
        }
        ResolvedEntry::Symlink {
            target: link_target,
        } => {
            let resolved_target = guard.prepare_leaf_parent(target)?;
            guard.create_symlink_replacing(&resolved_target, &link_target)?;
            report.symlinks_created += 1;
        }
        ResolvedEntry::EmptyDir => {
            guard.ensure_dir(target)?;
            report.empty_directories_created += 1;
            report.directories_created += 1;
        }
        ResolvedEntry::Dir => {
            guard.ensure_dir(target)?;
            report.directories_created += 1;
        }
    }
    Ok(())
}

fn apply_file_metadata(path: &Path, meta: &EntityMeta) -> Result<()> {
    fs::set_permissions(path, fs::Permissions::from_mode(meta.mode & 0o7777))
        .with_context(|| format!("failed to set permissions on {}", path.display()))?;
    if let Ok(parsed) = DateTime::parse_from_rfc3339(&meta.mtime) {
        let utc = parsed.with_timezone(&Utc);
        set_mtime(path, utc)?;
    }
    Ok(())
}

fn set_mtime(path: &Path, when: DateTime<Utc>) -> Result<()> {
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| anyhow!("path contains NUL: {}", path.display()))?;
    let secs = when.timestamp();
    let nsecs = when.timestamp_subsec_nanos() as i64;
    let times = [
        libc::timespec {
            tv_sec: secs as libc::time_t,
            tv_nsec: nsecs,
        },
        libc::timespec {
            tv_sec: secs as libc::time_t,
            tv_nsec: nsecs,
        },
    ];
    let rc = unsafe { libc::utimensat(libc::AT_FDCWD, c_path.as_ptr(), times.as_ptr(), 0) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("failed to set mtime on {}", path.display()));
    }
    Ok(())
}
