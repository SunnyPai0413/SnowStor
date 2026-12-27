//! Incremental hardlink projection of SQLite trees into `<data_root>/views/`.
//!
//! Each tree is projected to `<data_root>/views/{tree_name}/...` on the same
//! filesystem as `blobs/`:
//!
//! * file entities become hardlinks to `blobs/{aa}/{bb}/{alg}-{hex}`;
//! * group entities, explicit empty directories (`entity_id = NULL`), and
//!   implicit parent directories become real directories;
//! * symlink entities become symlinks to `meta_json.symlink_target` and are
//!   never followed or written through.
//!
//! Materialization is an incremental diff against the current on-disk view:
//! unchanged hardlinks (same `(dev, ino)`) are left untouched, changed entries
//! are replaced atomically through a same-directory temporary name, and stale
//! entries are unlinked/rmdir'd bottom-up. It never performs a recursive
//! delete-and-rebuild of a live tree, and it never falls back to copying when
//! `blobs/` and `views/` are on different filesystems.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use snowstor_core::{validate_tree_name, validate_virtual_path, EntityKind};
use snowstor_db::{EntityRecord, MetaDb};
use snowstor_storage::LocalFsBlobStore;

use crate::safe_fs;

/// Directory under the data root holding projected read-only views.
pub const VIEWS_DIR: &str = "views";

/// Statistics produced by one materialize run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MaterializeReport {
    /// File hardlinks created or replaced.
    pub linked: usize,
    /// Expected entries that already matched the on-disk view.
    pub unchanged: usize,
    /// Stale files/symlinks unlinked (including deleted-tree residues).
    pub unlinked: usize,
    /// Expected directories created or replaced.
    pub dirs_created: usize,
    /// Stale directories removed (including deleted-tree residues).
    pub dirs_removed: usize,
    /// Symlinks created or retargeted.
    pub symlinks_updated: usize,
}

impl MaterializeReport {
    /// Accumulate another report into this one.
    pub fn merge(&mut self, other: &Self) {
        self.linked += other.linked;
        self.unchanged += other.unchanged;
        self.unlinked += other.unlinked;
        self.dirs_created += other.dirs_created;
        self.dirs_removed += other.dirs_removed;
        self.symlinks_updated += other.symlinks_updated;
    }
}

enum ExpectedKind {
    Dir,
    File { blob_path: PathBuf },
    Symlink { target: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiskKind {
    Dir,
    File,
    Symlink,
    Other,
}

struct DiskEntry {
    kind: DiskKind,
    dev: u64,
    ino: u64,
    target: Option<PathBuf>,
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Materialize a single tree, or all trees plus deleted-tree cleanup when
/// `tree` is `None`.
pub fn materialize(
    db: &MetaDb,
    store: &LocalFsBlobStore,
    tree: Option<&str>,
    dry_run: bool,
) -> Result<MaterializeReport> {
    match tree {
        Some(name) => materialize_tree(db, store, name, dry_run),
        None => materialize_all(db, store, dry_run),
    }
}

/// Materialize one existing tree into `views/{tree}`.
pub fn materialize_tree(
    db: &MetaDb,
    store: &LocalFsBlobStore,
    tree: &str,
    dry_run: bool,
) -> Result<MaterializeReport> {
    validate_tree_name(tree).map_err(|err| anyhow!("invalid tree name {tree:?}: {err}"))?;
    if db.get_tree_by_name(tree)?.is_none() {
        bail!("tree not found: {tree}");
    }
    let views_root = ensure_views_root(store, dry_run)?;
    materialize_one_tree(db, store, &views_root, tree, dry_run)
}

/// Materialize every tree in `list_trees()` and clean `views/` directories of
/// trees that no longer exist in SQLite.
pub fn materialize_all(
    db: &MetaDb,
    store: &LocalFsBlobStore,
    dry_run: bool,
) -> Result<MaterializeReport> {
    let trees = db.list_trees()?;
    let views_root = ensure_views_root(store, dry_run)?;
    let mut report = MaterializeReport::default();
    for tree in &trees {
        let tree_report = materialize_one_tree(db, store, &views_root, &tree.name, dry_run)?;
        report.merge(&tree_report);
    }
    let cleanup_report = cleanup_deleted_trees(db, &views_root, dry_run)?;
    report.merge(&cleanup_report);
    Ok(report)
}

fn materialize_one_tree(
    db: &MetaDb,
    store: &LocalFsBlobStore,
    views_root: &Path,
    tree: &str,
    dry_run: bool,
) -> Result<MaterializeReport> {
    validate_tree_name(tree).map_err(|err| anyhow!("invalid tree name {tree:?}: {err}"))?;
    let tree_root = views_root.join(tree);
    ensure_within_tree(views_root, &tree_root)?;

    let expected = build_expected(db, store, tree)?;
    let (disk, non_empty_dirs) = scan_tree_root(views_root, tree)?;
    let report = preflight_and_stats(store.blobs_root(), &expected, &disk, &non_empty_dirs)?;
    if !dry_run {
        apply_tree(store.blobs_root(), &tree_root, &expected, &disk)?;
    }
    Ok(report)
}

fn ensure_views_root(store: &LocalFsBlobStore, dry_run: bool) -> Result<PathBuf> {
    let data_root = store.data_root();
    let blobs_root = store.blobs_root();
    let views_root = data_root.join(VIEWS_DIR);

    let blobs_meta = fs::symlink_metadata(blobs_root)
        .with_context(|| format!("failed to stat blob root {}", blobs_root.display()))?;
    if blobs_meta.file_type().is_symlink() || !blobs_meta.file_type().is_dir() {
        bail!(
            "blob root {} must be a real directory (symlinks are not followed)",
            blobs_root.display()
        );
    }
    let blobs_dev = blobs_meta.dev();

    match fs::symlink_metadata(&views_root) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                bail!(
                    "views root {} is a symlink; refusing to follow it",
                    views_root.display()
                );
            }
            if !meta.file_type().is_dir() {
                bail!(
                    "views root {} exists and is not a directory",
                    views_root.display()
                );
            }
            ensure_same_device(blobs_dev, meta.dev(), &views_root)?;
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            let data_meta = fs::metadata(data_root)
                .with_context(|| format!("failed to stat data root {}", data_root.display()))?;
            ensure_same_device(blobs_dev, data_meta.dev(), &views_root)?;
            if !dry_run {
                match fs::create_dir(&views_root) {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                    Err(err) => {
                        return Err(err).with_context(|| {
                            format!("failed to create views root {}", views_root.display())
                        })
                    }
                }
                let meta = fs::symlink_metadata(&views_root).with_context(|| {
                    format!("failed to stat views root {}", views_root.display())
                })?;
                if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                    bail!(
                        "views root {} must be a real directory (symlinks are not followed)",
                        views_root.display()
                    );
                }
                ensure_same_device(blobs_dev, meta.dev(), &views_root)?;
            }
        }
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to stat views root {}", views_root.display()))
        }
    }
    Ok(views_root)
}

fn ensure_same_device(blobs_dev: u64, views_dev: u64, views_root: &Path) -> Result<()> {
    if blobs_dev != views_dev {
        bail!(
            "blobs/ and views/ must reside on the same filesystem: {} has st_dev {} but blobs/ has st_dev {}; refusing to fall back to copying",
            views_root.display(),
            views_dev,
            blobs_dev
        );
    }
    Ok(())
}

fn is_exdev_error(err: &std::io::Error) -> bool {
    err.raw_os_error() == Some(libc::EXDEV)
}

fn map_link_error(err: std::io::Error, source: &Path, dest: &Path) -> anyhow::Error {
    if is_exdev_error(&err) {
        anyhow!(
            "failed to hardlink {} -> {}: EXDEV (blobs/ and views/ must reside on the same filesystem; refusing to fall back to copying)",
            source.display(),
            dest.display()
        )
    } else {
        anyhow!(
            "failed to hardlink {} -> {}: {}",
            source.display(),
            dest.display(),
            err
        )
    }
}

fn build_expected(
    db: &MetaDb,
    store: &LocalFsBlobStore,
    tree: &str,
) -> Result<BTreeMap<String, ExpectedKind>> {
    let entries = db.list_tree_entries(tree)?;
    let mut entity_cache: HashMap<String, EntityRecord> = HashMap::new();
    let mut explicit: Vec<(String, ExpectedKind)> = Vec::with_capacity(entries.len());

    for entry in entries {
        validate_virtual_path(&entry.virtual_path).map_err(|err| {
            anyhow!(
                "invalid virtual path {:?} in tree {tree}: {err}",
                entry.virtual_path
            )
        })?;
        let kind = match entry.entity_id.as_deref() {
            None => ExpectedKind::Dir,
            Some(entity_id) => {
                let entity = match entity_cache.get(entity_id) {
                    Some(entity) => entity.clone(),
                    None => {
                        let entity = db.get_entity(entity_id)?.ok_or_else(|| {
                            anyhow!(
                                "tree entry {} references missing entity {}",
                                entry.virtual_path,
                                entity_id
                            )
                        })?;
                        entity_cache.insert(entity_id.to_string(), entity.clone());
                        entity
                    }
                };
                match entity.kind {
                    EntityKind::Group => ExpectedKind::Dir,
                    EntityKind::File => {
                        let blob_hash = entity.blob_hash.ok_or_else(|| {
                            anyhow!(
                                "file entity {} at {} has no blob_hash",
                                entity.id,
                                entry.virtual_path
                            )
                        })?;
                        let blob_path = store.resolve_path(&blob_hash);
                        ExpectedKind::File { blob_path }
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
                Some(_) => {
                    bail!(
                        "tree entry {path} requires directory parent {parent}, but a non-directory entry exists there"
                    )
                }
                None => {
                    expected.insert(parent, ExpectedKind::Dir);
                }
            }
        }
    }
    Ok(expected)
}

/// Scan `views/{tree}` using directory descriptors anchored at `views_root`.
///
/// Every component is opened with `O_DIRECTORY|O_NOFOLLOW` and every entry is
/// inspected with `fstatat(AT_SYMLINK_NOFOLLOW)`/`readlinkat`, so a symlink
/// swapped in during the scan can neither redirect traversal outside the view
/// tree nor be followed.
fn scan_tree_root(
    views_root: &Path,
    tree: &str,
) -> Result<(BTreeMap<String, DiskEntry>, BTreeSet<String>)> {
    let mut disk = BTreeMap::new();
    let views_fd = match safe_fs::open_dir_nofollow(views_root) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Ok((disk, BTreeSet::new()));
        }
        Err(err)
            if err.raw_os_error() == Some(libc::ELOOP)
                || err.raw_os_error() == Some(libc::ENOTDIR) =>
        {
            bail!(
                "views root {} is a symlink or non-directory; refusing to follow it",
                views_root.display()
            );
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "failed to open views root {} for scanning",
                    views_root.display()
                )
            })
        }
    };
    let tree_root = views_root.join(tree);
    let tree_fd = match safe_fs::openat_dir_nofollow(views_fd.as_raw_fd(), OsStr::new(tree)) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Ok((disk, BTreeSet::new()));
        }
        Err(err)
            if err.raw_os_error() == Some(libc::ELOOP)
                || err.raw_os_error() == Some(libc::ENOTDIR) =>
        {
            bail!(
                "view tree path {} is a symlink or non-directory; refusing to follow it",
                tree_root.display()
            );
        }
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to open view tree path {}", tree_root.display()))
        }
    };
    walk_disk_at(tree_fd.as_raw_fd(), Path::new(""), &mut disk)?;
    let non_empty_dirs = collect_non_empty_parents(&disk);
    Ok((disk, non_empty_dirs))
}

fn walk_disk_at(
    dir_fd: RawFd,
    rel_prefix: &Path,
    disk: &mut BTreeMap<String, DiskEntry>,
) -> Result<()> {
    let names = safe_fs::read_dir_names(dir_fd)
        .with_context(|| format!("failed to read view directory {}", rel_prefix.display()))?;

    for name in names {
        let rel_buf = rel_prefix.join(&name);
        let rel_path = rel_buf
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 path in view: {}", rel_buf.display()))?
            .replace(std::path::MAIN_SEPARATOR, "/");
        let stat = match safe_fs::fstatat_nofollow(dir_fd, &name) {
            Ok(stat) => stat,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("failed to stat view path {}", rel_buf.display()))
            }
        };
        let entry = if safe_fs::mode_is_symlink(&stat) {
            let target = safe_fs::readlinkat(dir_fd, &name)
                .with_context(|| format!("failed to read view symlink {}", rel_buf.display()))?;
            DiskEntry {
                kind: DiskKind::Symlink,
                dev: stat.st_dev,
                ino: stat.st_ino,
                target: Some(PathBuf::from(target)),
            }
        } else if safe_fs::mode_is_dir(&stat) {
            let child_fd = match safe_fs::openat_dir_nofollow(dir_fd, &name) {
                Ok(fd) => fd,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err)
                    if err.raw_os_error() == Some(libc::ELOOP)
                        || err.raw_os_error() == Some(libc::ENOTDIR) =>
                {
                    bail!(
                        "refusing to traverse view path {}: entry changed to a symlink or non-directory during scan",
                        rel_buf.display()
                    );
                }
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("failed to open view directory {}", rel_buf.display())
                    })
                }
            };
            let dir_stat = safe_fs::fstat_fd(child_fd.as_raw_fd())
                .with_context(|| format!("failed to stat view directory {}", rel_buf.display()))?;
            walk_disk_at(child_fd.as_raw_fd(), &rel_buf, disk)?;
            DiskEntry {
                kind: DiskKind::Dir,
                dev: dir_stat.st_dev,
                ino: dir_stat.st_ino,
                target: None,
            }
        } else if safe_fs::mode_is_file(&stat) {
            DiskEntry {
                kind: DiskKind::File,
                dev: stat.st_dev,
                ino: stat.st_ino,
                target: None,
            }
        } else {
            DiskEntry {
                kind: DiskKind::Other,
                dev: stat.st_dev,
                ino: stat.st_ino,
                target: None,
            }
        };
        disk.insert(rel_path, entry);
    }
    Ok(())
}

fn collect_non_empty_parents(disk: &BTreeMap<String, DiskEntry>) -> BTreeSet<String> {
    let mut parents = BTreeSet::new();
    for path in disk.keys() {
        let mut current = path.as_str();
        while let Some(index) = current.rfind('/') {
            current = &current[..index];
            parents.insert(current.to_string());
        }
    }
    parents
}

/// A blob opened relative to the `blobs/` root directory descriptor. Keeping
/// the file descriptor alive pins the inode while the hardlink is created and
/// verified.
struct AnchoredBlob {
    parent_fd: OwnedFd,
    file_name: OsString,
    _file_fd: OwnedFd,
    dev: u64,
    ino: u64,
    path: PathBuf,
}

fn open_blob_entry(
    blobs_root_fd: RawFd,
    blobs_root: &Path,
    blob_path: &Path,
) -> Result<AnchoredBlob> {
    let rel = blob_path.strip_prefix(blobs_root).map_err(|_| {
        anyhow!(
            "blob path {} is not under blobs root {}",
            blob_path.display(),
            blobs_root.display()
        )
    })?;
    let mut components: Vec<OsString> = Vec::new();
    for component in rel.components() {
        match component {
            std::path::Component::Normal(name) => components.push(name.to_os_string()),
            _ => bail!(
                "refusing to open blob path {} with unexpected path components",
                blob_path.display()
            ),
        }
    }
    let file_name = components.pop().ok_or_else(|| {
        anyhow!(
            "blob path {} has no file name component",
            blob_path.display()
        )
    })?;
    let mut current = safe_fs::dup_cloexec(blobs_root_fd).with_context(|| {
        format!(
            "failed to duplicate blobs root {} descriptor",
            blobs_root.display()
        )
    })?;
    for dir_name in &components {
        current = match safe_fs::openat_dir_nofollow(current.as_raw_fd(), dir_name) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Err(err).with_context(|| {
                    format!("failed to open blob directory for {}", blob_path.display())
                })
            }
            Err(err)
                if err.raw_os_error() == Some(libc::ELOOP)
                    || err.raw_os_error() == Some(libc::ENOTDIR) =>
            {
                bail!(
                    "refusing to open blob path {}: parent component {:?} is a symlink or non-directory (symlinks are never followed)",
                    blob_path.display(),
                    dir_name.to_string_lossy()
                );
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to open blob directory for {}", blob_path.display())
                })
            }
        };
    }
    let file_fd = match safe_fs::openat_file_nofollow(current.as_raw_fd(), &file_name) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            return Err(err).with_context(|| format!("failed to open blob {}", blob_path.display()))
        }
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
            bail!(
                "blob path {} is a symlink; refusing to follow it",
                blob_path.display()
            );
        }
        Err(err) => {
            return Err(err).with_context(|| format!("failed to open blob {}", blob_path.display()))
        }
    };
    let stat = safe_fs::fstat_fd(file_fd.as_raw_fd())
        .with_context(|| format!("failed to stat blob {}", blob_path.display()))?;
    if !safe_fs::mode_is_file(&stat) {
        bail!("blob path {} is not a regular file", blob_path.display());
    }
    Ok(AnchoredBlob {
        parent_fd: current,
        file_name,
        _file_fd: file_fd,
        dev: stat.st_dev,
        ino: stat.st_ino,
        path: blob_path.to_path_buf(),
    })
}

fn preflight_and_stats(
    blobs_root: &Path,
    expected: &BTreeMap<String, ExpectedKind>,
    disk: &BTreeMap<String, DiskEntry>,
    non_empty_dirs: &BTreeSet<String>,
) -> Result<MaterializeReport> {
    // Every parent component of every expected path must be safe when present
    // on disk: a symlinked parent is always fail-closed, while a regular file or
    // other non-directory parent is only allowed when the expected tree plans
    // that path as a directory (it will be replaced via `ensure_directory_at`).
    for path in expected.keys() {
        ensure_parent_chain_safe_on_disk(path, expected, disk)?;
    }

    let mut report = MaterializeReport::default();
    let mut blob_identities: HashMap<PathBuf, (u64, u64)> = HashMap::new();
    let needs_blobs = expected
        .values()
        .any(|kind| matches!(kind, ExpectedKind::File { .. }));
    let blobs_fd = if needs_blobs {
        Some(
            safe_fs::open_dir_nofollow(blobs_root)
                .with_context(|| format!("failed to open blobs root {}", blobs_root.display()))?,
        )
    } else {
        None
    };

    for (path, kind) in expected {
        match kind {
            ExpectedKind::Dir => match disk.get(path) {
                Some(entry) if entry.kind == DiskKind::Dir => report.unchanged += 1,
                _ => report.dirs_created += 1,
            },
            ExpectedKind::File { blob_path } => {
                let identity = match blob_identities.get(blob_path) {
                    Some(identity) => *identity,
                    None => {
                        let blobs_fd = blobs_fd
                            .as_ref()
                            .ok_or_else(|| anyhow!("blobs root descriptor missing"))?;
                        let blob = open_blob_entry(blobs_fd.as_raw_fd(), blobs_root, blob_path)
                            .with_context(|| {
                                format!(
                                    "failed to stat blob {} required by view entry {path}",
                                    blob_path.display()
                                )
                            })?;
                        let identity = (blob.dev, blob.ino);
                        blob_identities.insert(blob_path.clone(), identity);
                        identity
                    }
                };
                let same = disk.get(path).is_some_and(|entry| {
                    entry.kind == DiskKind::File
                        && entry.dev == identity.0
                        && entry.ino == identity.1
                });
                if same {
                    report.unchanged += 1;
                } else {
                    report.linked += 1;
                }
            }
            ExpectedKind::Symlink { target } => {
                let same = disk.get(path).is_some_and(|entry| {
                    entry.kind == DiskKind::Symlink
                        && entry.target.as_deref() == Some(Path::new(target))
                });
                if same {
                    report.unchanged += 1;
                } else {
                    report.symlinks_updated += 1;
                }
            }
        }

        if let Some(entry) = disk.get(path) {
            if entry.kind == DiskKind::Dir
                && !matches!(kind, ExpectedKind::Dir)
                && non_empty_dirs.contains(path)
            {
                bail!(
                    "cannot materialize a non-directory at view path {path}: existing directory is not empty (fail-closed)"
                );
            }
        }
    }

    for (path, entry) in disk {
        if expected.contains_key(path) {
            continue;
        }
        if entry.kind == DiskKind::Dir {
            report.dirs_removed += 1;
        } else {
            report.unlinked += 1;
        }
    }

    Ok(report)
}

fn ensure_parent_chain_safe_on_disk(
    path: &str,
    expected: &BTreeMap<String, ExpectedKind>,
    disk: &BTreeMap<String, DiskEntry>,
) -> Result<()> {
    let segments: Vec<&str> = path.split('/').collect();
    for depth in 1..segments.len() {
        let parent = segments[..depth].join("/");
        if let Some(entry) = disk.get(&parent) {
            match entry.kind {
                DiskKind::Dir => {}
                DiskKind::Symlink => bail!(
                    "refusing to materialize {path}: parent path {parent} is a symlink (symlinks are never followed)"
                ),
                DiskKind::File | DiskKind::Other => {
                    if !matches!(expected.get(&parent), Some(ExpectedKind::Dir)) {
                        bail!(
                            "refusing to materialize {path}: parent path {parent} exists and is not a directory"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}

fn apply_tree(
    blobs_root: &Path,
    tree_root: &Path,
    expected: &BTreeMap<String, ExpectedKind>,
    disk: &BTreeMap<String, DiskEntry>,
) -> Result<()> {
    let views_root = tree_root
        .parent()
        .ok_or_else(|| anyhow!("view tree path {} has no parent", tree_root.display()))?;
    ensure_within_tree(views_root, tree_root)?;
    let tree_name = tree_root.file_name().ok_or_else(|| {
        anyhow!(
            "view tree path {} has no file name component",
            tree_root.display()
        )
    })?;
    let views_fd = match safe_fs::open_dir_nofollow(views_root) {
        Ok(fd) => fd,
        Err(err)
            if err.raw_os_error() == Some(libc::ELOOP)
                || err.raw_os_error() == Some(libc::ENOTDIR) =>
        {
            bail!(
                "views root {} is a symlink or non-directory; refusing to follow it",
                views_root.display()
            );
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "failed to open views root {} for materialization",
                    views_root.display()
                )
            })
        }
    };
    let tree_root_fd = match safe_fs::openat_dir_nofollow(views_fd.as_raw_fd(), tree_name) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => {
            match safe_fs::mkdirat(views_fd.as_raw_fd(), tree_name, 0o755) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!(
                            "failed to create view tree directory {}",
                            tree_root.display()
                        )
                    })
                }
            }
            match safe_fs::openat_dir_nofollow(views_fd.as_raw_fd(), tree_name) {
                Ok(fd) => fd,
                Err(err)
                    if err.raw_os_error() == Some(libc::ELOOP)
                        || err.raw_os_error() == Some(libc::ENOTDIR) =>
                {
                    bail!(
                        "view tree path {} is a symlink or non-directory; refusing to follow it",
                        tree_root.display()
                    );
                }
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("failed to open view tree directory {}", tree_root.display())
                    })
                }
            }
        }
        Err(err)
            if err.raw_os_error() == Some(libc::ELOOP)
                || err.raw_os_error() == Some(libc::ENOTDIR) =>
        {
            bail!(
                "view tree path {} is a symlink or non-directory; refusing to follow it",
                tree_root.display()
            );
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!("failed to open view tree directory {}", tree_root.display())
            })
        }
    };

    // 1. Ensure all expected directories exist, parents before children.
    let mut dirs: Vec<&String> = expected
        .iter()
        .filter_map(|(path, kind)| matches!(kind, ExpectedKind::Dir).then_some(path))
        .collect();
    dirs.sort_by(|left, right| {
        path_depth(left)
            .cmp(&path_depth(right))
            .then_with(|| left.cmp(right))
    });
    for path in dirs {
        let (parent_fd, leaf) =
            open_parent_dir_fd(tree_root_fd.as_raw_fd(), tree_root, path, true)?
                .ok_or_else(|| anyhow!("missing parent directory while projecting {path}"))?;
        let target = tree_root.join(path);
        ensure_within_tree(tree_root, &target)?;
        ensure_directory_at(parent_fd.as_raw_fd(), &leaf, &target)?;
    }

    // 2. Apply expected files and symlinks.
    let mut leaves: Vec<(&String, &ExpectedKind)> = expected
        .iter()
        .filter(|(_, kind)| !matches!(kind, ExpectedKind::Dir))
        .collect();
    leaves.sort_by(|left, right| left.0.cmp(right.0));
    let needs_blobs = leaves
        .iter()
        .any(|(_, kind)| matches!(kind, ExpectedKind::File { .. }));
    let blobs_fd = if needs_blobs {
        Some(safe_fs::open_dir_nofollow(blobs_root).with_context(|| {
            format!(
                "failed to open blobs root {} for materialization",
                blobs_root.display()
            )
        })?)
    } else {
        None
    };
    for (path, kind) in leaves {
        match kind {
            ExpectedKind::File { blob_path } => {
                let blobs_fd = blobs_fd
                    .as_ref()
                    .ok_or_else(|| anyhow!("blobs root descriptor missing"))?;
                apply_file_in_tree(
                    tree_root_fd.as_raw_fd(),
                    tree_root,
                    path,
                    blob_path,
                    blobs_fd.as_raw_fd(),
                    blobs_root,
                )?;
            }
            ExpectedKind::Symlink {
                target: link_target,
            } => {
                apply_symlink_in_tree(tree_root_fd.as_raw_fd(), tree_root, path, link_target)?;
            }
            ExpectedKind::Dir => unreachable!(),
        }
    }

    // 3. Remove stale leaves that are not part of the expected set.
    for (path, entry) in disk {
        if expected.contains_key(path) || entry.kind == DiskKind::Dir {
            continue;
        }
        let Some((parent_fd, leaf)) =
            open_parent_dir_fd_for_disk_entry(tree_root_fd.as_raw_fd(), tree_root, path, false)?
        else {
            continue;
        };
        let target = tree_root.join(path);
        ensure_within_tree(tree_root, &target)?;
        match safe_fs::fstatat_nofollow(parent_fd.as_raw_fd(), &leaf) {
            Ok(stat) if safe_fs::mode_is_dir(&stat) => {
                bail!(
                    "refusing to unlink stale view entry {}: path is now a directory",
                    target.display()
                );
            }
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to stat stale view entry {}", target.display())
                })
            }
        }
        match safe_fs::unlinkat(parent_fd.as_raw_fd(), &leaf, false) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) if err.raw_os_error() == Some(libc::EISDIR) => {
                bail!(
                    "refusing to unlink stale view entry {}: path became a directory",
                    target.display()
                );
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to unlink stale view entry {}", target.display())
                })
            }
        }
    }

    // 4. Remove stale directories bottom-up.
    let mut stale_dirs: Vec<&String> = disk
        .iter()
        .filter_map(|(path, entry)| {
            (entry.kind == DiskKind::Dir && !expected.contains_key(path)).then_some(path)
        })
        .collect();
    stale_dirs.sort_by(|left, right| {
        path_depth(right)
            .cmp(&path_depth(left))
            .then_with(|| right.cmp(left))
    });
    for path in stale_dirs {
        let target = tree_root.join(path);
        ensure_within_tree(tree_root, &target)?;
        remove_stale_view_directory(tree_root_fd.as_raw_fd(), tree_root, path, &target)?;
    }

    Ok(())
}

/// Remove one stale directory bottom-up using a directory-fd chain anchored at
/// `tree_root`. Every parent component is opened with `O_DIRECTORY|O_NOFOLLOW`
/// and the target is re-checked with `fstatat(AT_SYMLINK_NOFOLLOW)` right
/// before `unlinkat(AT_REMOVEDIR)`, eliminating the scan-to-remove TOCTOU
/// window and failing closed on any symlink or non-directory component.
fn remove_stale_view_directory(
    tree_root_fd: RawFd,
    tree_root: &Path,
    rel_path: &str,
    display: &Path,
) -> Result<()> {
    let root_fd = safe_fs::dup_cloexec(tree_root_fd).with_context(|| {
        format!(
            "failed to duplicate view tree root {} for stale directory cleanup",
            tree_root.display()
        )
    })?;
    let segments: Vec<&str> = rel_path.split('/').collect();
    let mut current = root_fd;
    for (index, segment) in segments.iter().enumerate() {
        let name = OsStr::new(segment);
        let is_target = index + 1 == segments.len();
        if is_target {
            let stat = match safe_fs::fstatat_nofollow(current.as_raw_fd(), name) {
                Ok(stat) => stat,
                Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!(
                            "failed to stat stale view directory {} for removal",
                            display.display()
                        )
                    })
                }
            };
            if safe_fs::mode_is_symlink(&stat) {
                bail!(
                    "refusing to remove stale view directory {}: path is now a symlink (symlinks are never followed)",
                    display.display()
                );
            }
            if !safe_fs::mode_is_dir(&stat) {
                bail!(
                    "refusing to remove stale view directory {}: path is no longer a directory",
                    display.display()
                );
            }
            return match safe_fs::unlinkat(current.as_raw_fd(), name, true) {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
                Err(err)
                    if err.raw_os_error() == Some(libc::ENOTDIR)
                        || err.raw_os_error() == Some(libc::ELOOP) =>
                {
                    bail!(
                        "refusing to remove stale view directory {}: path was replaced by a symlink or non-directory",
                        display.display()
                    );
                }
                Err(err) => Err(err).with_context(|| {
                    format!(
                        "failed to remove stale view directory {}",
                        display.display()
                    )
                }),
            };
        }

        current = match safe_fs::openat_dir_nofollow(current.as_raw_fd(), name) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err)
                if err.raw_os_error() == Some(libc::ELOOP)
                    || err.raw_os_error() == Some(libc::ENOTDIR) =>
            {
                let parent = segments[..=index].join("/");
                bail!(
                    "refusing to remove stale view directory {}: parent path {} is a symlink or non-directory (symlinks are never followed)",
                    display.display(),
                    parent
                );
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to open parent directory while removing stale view directory {}",
                        display.display()
                    )
                })
            }
        };
    }
    Ok(())
}

/// Open the parent directory of `rel_path` relative to the already-open
/// `tree_root_fd` by walking each component with `openat(O_DIRECTORY|O_NOFOLLOW)`.
/// Missing parent directories are created with `mkdirat` when `create_missing`
/// is true; a symlinked or non-directory parent always fails closed.
fn open_parent_dir_fd(
    tree_root_fd: RawFd,
    tree_root: &Path,
    rel_path: &str,
    create_missing: bool,
) -> Result<Option<(OwnedFd, OsString)>> {
    validate_virtual_path(rel_path)
        .map_err(|err| anyhow!("invalid virtual path {rel_path:?}: {err}"))?;
    open_parent_dir_fd_inner(tree_root_fd, tree_root, rel_path, create_missing)
}

/// Like [`open_parent_dir_fd`], but for stale entries discovered on disk whose
/// names are not valid virtual paths (for example a file name containing a
/// backslash). Such entries must still be removable so they cannot block
/// materialization; every component is still opened relative to an anchored
/// directory fd with `O_NOFOLLOW` and never traverses `.`/`..` or an empty
/// component.
fn open_parent_dir_fd_for_disk_entry(
    tree_root_fd: RawFd,
    tree_root: &Path,
    rel_path: &str,
    create_missing: bool,
) -> Result<Option<(OwnedFd, OsString)>> {
    if rel_path.is_empty() || rel_path.contains('\0') {
        bail!("invalid on-disk view path {rel_path:?}");
    }
    for segment in rel_path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            bail!("refusing to traverse on-disk view path {rel_path:?} with unsafe component");
        }
    }
    open_parent_dir_fd_inner(tree_root_fd, tree_root, rel_path, create_missing)
}

fn open_parent_dir_fd_inner(
    tree_root_fd: RawFd,
    tree_root: &Path,
    rel_path: &str,
    create_missing: bool,
) -> Result<Option<(OwnedFd, OsString)>> {
    let segments: Vec<&str> = rel_path.split('/').collect();
    let leaf = segments
        .last()
        .filter(|leaf| !leaf.is_empty())
        .ok_or_else(|| anyhow!("invalid virtual path {rel_path:?}: empty leaf"))?;
    let mut current = safe_fs::dup_cloexec(tree_root_fd).with_context(|| {
        format!(
            "failed to duplicate view tree root descriptor for {}",
            tree_root.display()
        )
    })?;
    for (index, segment) in segments[..segments.len() - 1].iter().enumerate() {
        let name = OsStr::new(segment);
        let parent_display = tree_root.join(segments[..=index].join("/"));
        let next = match safe_fs::openat_dir_nofollow(current.as_raw_fd(), name) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound && !create_missing => return Ok(None),
            Err(err) if err.kind() == ErrorKind::NotFound => {
                match safe_fs::mkdirat(current.as_raw_fd(), name, 0o755) {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::AlreadyExists => {}
                    Err(err) => {
                        return Err(err).with_context(|| {
                            format!(
                                "failed to create view parent directory {}",
                                parent_display.display()
                            )
                        })
                    }
                }
                safe_fs::openat_dir_nofollow(current.as_raw_fd(), name).map_err(|err| {
                    if err.raw_os_error() == Some(libc::ELOOP)
                        || err.raw_os_error() == Some(libc::ENOTDIR)
                    {
                        anyhow!(
                            "refusing to project {rel_path}: parent path {} is a symlink or non-directory (symlinks are never followed)",
                            parent_display.display()
                        )
                    } else {
                        anyhow!(
                            "failed to open view parent directory {} while projecting {rel_path}: {err}",
                            parent_display.display()
                        )
                    }
                })?
            }
            Err(err)
                if err.raw_os_error() == Some(libc::ELOOP)
                    || err.raw_os_error() == Some(libc::ENOTDIR) =>
            {
                bail!(
                    "refusing to project {rel_path}: parent path {} is a symlink or non-directory (symlinks are never followed)",
                    parent_display.display()
                );
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to open view parent directory {} while projecting {rel_path}",
                        parent_display.display()
                    )
                })
            }
        };
        current = next;
    }
    Ok(Some((current, OsString::from(leaf))))
}

/// Ensure `leaf` inside `parent_fd` is a real directory, replacing a
/// file/symlink entry via `unlinkat` (which never follows symlinks) and
/// creating it with `mkdirat`.
fn ensure_directory_at(parent_fd: RawFd, leaf: &OsStr, display: &Path) -> Result<()> {
    match safe_fs::fstatat_nofollow(parent_fd, leaf) {
        Ok(stat) if safe_fs::mode_is_dir(&stat) => return Ok(()),
        Ok(_) => match safe_fs::unlinkat(parent_fd, leaf, false) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
            Err(err)
                if err.raw_os_error() == Some(libc::EISDIR)
                    || err.raw_os_error() == Some(libc::EPERM) =>
            {
                let stat = safe_fs::fstatat_nofollow(parent_fd, leaf).with_context(|| {
                    format!(
                        "failed to re-stat view directory {} after concurrent replacement",
                        display.display()
                    )
                })?;
                if safe_fs::mode_is_dir(&stat) {
                    return Ok(());
                }
                bail!(
                    "refusing to replace view path {}: entry changed type during materialization",
                    display.display()
                );
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to replace non-directory with directory {}",
                        display.display()
                    )
                })
            }
        },
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to stat view directory {}", display.display()))
        }
    }
    match safe_fs::mkdirat(parent_fd, leaf, 0o755) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::AlreadyExists => {
            let stat = safe_fs::fstatat_nofollow(parent_fd, leaf).with_context(|| {
                format!(
                    "failed to re-stat view directory {} after creation",
                    display.display()
                )
            })?;
            if safe_fs::mode_is_dir(&stat) {
                Ok(())
            } else {
                bail!(
                    "refusing to replace view path {}: entry is a symlink or non-directory (symlinks are never followed)",
                    display.display()
                );
            }
        }
        Err(err) => Err(err)
            .with_context(|| format!("failed to create view directory {}", display.display())),
    }
}

fn apply_file_in_tree(
    tree_root_fd: RawFd,
    tree_root: &Path,
    rel_path: &str,
    blob_path: &Path,
    blobs_root_fd: RawFd,
    blobs_root: &Path,
) -> Result<()> {
    let (parent_fd, leaf) = open_parent_dir_fd(tree_root_fd, tree_root, rel_path, true)?
        .ok_or_else(|| anyhow!("missing parent directory while projecting {rel_path}"))?;
    apply_file_at(
        parent_fd.as_raw_fd(),
        &leaf,
        tree_root,
        rel_path,
        blob_path,
        blobs_root_fd,
        blobs_root,
    )
}

fn apply_file_at(
    parent_fd: RawFd,
    leaf: &OsStr,
    tree_root: &Path,
    rel_path: &str,
    blob_path: &Path,
    blobs_root_fd: RawFd,
    blobs_root: &Path,
) -> Result<()> {
    let target = tree_root.join(rel_path);
    ensure_within_tree(tree_root, &target)?;
    let blob = open_blob_entry(blobs_root_fd, blobs_root, blob_path).with_context(|| {
        format!(
            "failed to stat blob {} required by view entry {rel_path}",
            blob_path.display()
        )
    })?;

    match safe_fs::fstatat_nofollow(parent_fd, leaf) {
        Ok(stat) => {
            if safe_fs::mode_is_file(&stat) && stat.st_dev == blob.dev && stat.st_ino == blob.ino {
                return Ok(());
            }
            if safe_fs::mode_is_dir(&stat) {
                match safe_fs::unlinkat(parent_fd, leaf, true) {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err)
                        if err.raw_os_error() == Some(libc::ENOTEMPTY)
                            || err.raw_os_error() == Some(libc::EEXIST) =>
                    {
                        bail!(
                            "cannot materialize file at {rel_path}: existing directory is not empty (fail-closed)"
                        );
                    }
                    Err(err)
                        if err.raw_os_error() == Some(libc::ENOTDIR)
                            || err.raw_os_error() == Some(libc::ELOOP) => {}
                    Err(err) => {
                        return Err(err).with_context(|| {
                            format!("failed to remove directory {}", target.display())
                        })
                    }
                }
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to stat view path {}", target.display()))
        }
    }

    let temp_name = create_temp_hardlink_at(&blob, parent_fd, tree_root, rel_path)?;
    match safe_fs::fstatat_nofollow(parent_fd, &temp_name) {
        Ok(stat)
            if safe_fs::mode_is_file(&stat)
                && stat.st_dev == blob.dev
                && stat.st_ino == blob.ino => {}
        Ok(_) => {
            let _ = safe_fs::unlinkat(parent_fd, &temp_name, false);
            bail!(
                "refusing to materialize file at {rel_path}: temporary hardlink does not match blob {} (concurrent replacement)",
                blob.path.display()
            );
        }
        Err(err) => {
            let _ = safe_fs::unlinkat(parent_fd, &temp_name, false);
            return Err(err).with_context(|| {
                format!(
                    "failed to verify temporary hardlink for view file {}",
                    target.display()
                )
            });
        }
    }
    if let Err(err) = safe_fs::renameat(parent_fd, &temp_name, parent_fd, leaf) {
        let _ = safe_fs::unlinkat(parent_fd, &temp_name, false);
        if err.raw_os_error() == Some(libc::EISDIR)
            || err.raw_os_error() == Some(libc::ENOTEMPTY)
            || err.raw_os_error() == Some(libc::EEXIST)
        {
            bail!(
                "cannot materialize file at {rel_path}: existing directory is not empty (fail-closed)"
            );
        }
        return Err(err).with_context(|| {
            format!(
                "failed to atomically replace view file {} with blob {}",
                target.display(),
                blob_path.display()
            )
        });
    }
    Ok(())
}

fn apply_symlink_in_tree(
    tree_root_fd: RawFd,
    tree_root: &Path,
    rel_path: &str,
    link_target: &str,
) -> Result<()> {
    let (parent_fd, leaf) = open_parent_dir_fd(tree_root_fd, tree_root, rel_path, true)?
        .ok_or_else(|| anyhow!("missing parent directory while projecting {rel_path}"))?;
    apply_symlink_at(
        parent_fd.as_raw_fd(),
        &leaf,
        tree_root,
        rel_path,
        link_target,
    )
}

fn apply_symlink_at(
    parent_fd: RawFd,
    leaf: &OsStr,
    tree_root: &Path,
    rel_path: &str,
    link_target: &str,
) -> Result<()> {
    let target = tree_root.join(rel_path);
    ensure_within_tree(tree_root, &target)?;
    match safe_fs::fstatat_nofollow(parent_fd, leaf) {
        Ok(stat) => {
            if safe_fs::mode_is_symlink(&stat) {
                let current = safe_fs::readlinkat(parent_fd, leaf)
                    .with_context(|| format!("failed to read view symlink {}", target.display()))?;
                if current.as_os_str() == OsStr::new(link_target) {
                    return Ok(());
                }
            }
            if safe_fs::mode_is_dir(&stat) {
                match safe_fs::unlinkat(parent_fd, leaf, true) {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err)
                        if err.raw_os_error() == Some(libc::ENOTEMPTY)
                            || err.raw_os_error() == Some(libc::EEXIST) =>
                    {
                        bail!(
                            "cannot materialize symlink at {rel_path}: existing directory is not empty (fail-closed)"
                        );
                    }
                    Err(err)
                        if err.raw_os_error() == Some(libc::ENOTDIR)
                            || err.raw_os_error() == Some(libc::ELOOP) => {}
                    Err(err) => {
                        return Err(err).with_context(|| {
                            format!("failed to remove directory {}", target.display())
                        })
                    }
                }
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to stat view path {}", target.display()))
        }
    }

    let temp_name = create_temp_symlink_at(link_target, parent_fd, rel_path)?;
    if let Err(err) = safe_fs::renameat(parent_fd, &temp_name, parent_fd, leaf) {
        let _ = safe_fs::unlinkat(parent_fd, &temp_name, false);
        if err.raw_os_error() == Some(libc::EISDIR)
            || err.raw_os_error() == Some(libc::ENOTEMPTY)
            || err.raw_os_error() == Some(libc::EEXIST)
        {
            bail!(
                "cannot materialize symlink at {rel_path}: existing directory is not empty (fail-closed)"
            );
        }
        return Err(err).with_context(|| {
            format!(
                "failed to atomically replace view symlink {} -> {}",
                target.display(),
                link_target
            )
        });
    }
    Ok(())
}

fn ensure_within_tree(tree_root: &Path, target: &Path) -> Result<()> {
    if !target.starts_with(tree_root) {
        bail!(
            "refusing to project path {} outside tree root {}",
            target.display(),
            tree_root.display()
        );
    }
    Ok(())
}

fn path_depth(path: &str) -> usize {
    path.split('/').count()
}

fn unique_temp_name(kind: &str) -> OsString {
    let counter = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    OsString::from(format!(
        ".snowstor-materialize-{}-{}-{}-{}.tmp",
        kind,
        std::process::id(),
        nanos,
        counter
    ))
}

fn create_temp_hardlink_at(
    blob: &AnchoredBlob,
    parent_fd: RawFd,
    tree_root: &Path,
    rel_path: &str,
) -> Result<OsString> {
    for _ in 0..16 {
        let temp_name = unique_temp_name("link");
        match safe_fs::hardlinkat(
            blob.parent_fd.as_raw_fd(),
            &blob.file_name,
            parent_fd,
            &temp_name,
        ) {
            Ok(()) => return Ok(temp_name),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(map_link_error(err, &blob.path, &tree_root.join(rel_path))),
        }
    }
    bail!(
        "failed to allocate a temporary hardlink name for view entry {rel_path} in {}",
        tree_root.display()
    )
}

fn create_temp_symlink_at(link_target: &str, parent_fd: RawFd, rel_path: &str) -> Result<OsString> {
    for _ in 0..16 {
        let temp_name = unique_temp_name("symlink");
        match safe_fs::symlinkat(OsStr::new(link_target), parent_fd, &temp_name) {
            Ok(()) => return Ok(temp_name),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to create temporary symlink for view entry {rel_path}")
                })
            }
        }
    }
    bail!("failed to allocate a temporary symlink name for view entry {rel_path}")
}

fn cleanup_deleted_trees(
    db: &MetaDb,
    views_root: &Path,
    dry_run: bool,
) -> Result<MaterializeReport> {
    let existing_trees: BTreeSet<String> =
        db.list_trees()?.into_iter().map(|tree| tree.name).collect();
    let mut report = MaterializeReport::default();

    let views_fd = match safe_fs::open_dir_nofollow(views_root) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(report),
        Err(err)
            if err.raw_os_error() == Some(libc::ELOOP)
                || err.raw_os_error() == Some(libc::ENOTDIR) =>
        {
            bail!(
                "views root {} is a symlink or non-directory; refusing to clean deleted trees",
                views_root.display()
            );
        }
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to open views root {}", views_root.display()))
        }
    };

    let child_names = safe_fs::read_dir_names(views_fd.as_raw_fd())
        .with_context(|| format!("failed to enumerate views root {}", views_root.display()))?;

    for name_os in child_names {
        let Some(name) = name_os.to_str() else {
            continue;
        };
        if validate_tree_name(name).is_err() {
            continue;
        }
        if existing_trees.contains(name) {
            continue;
        }
        let path = views_root.join(&name_os);
        let stat = match safe_fs::fstatat_nofollow(views_fd.as_raw_fd(), &name_os) {
            Ok(stat) => stat,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("failed to stat view path {}", path.display()))
            }
        };
        if safe_fs::mode_is_symlink(&stat) {
            report.unlinked += 1;
            if !dry_run {
                match safe_fs::unlinkat(views_fd.as_raw_fd(), &name_os, false) {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => {
                        return Err(err).with_context(|| {
                            format!(
                                "failed to unlink stale view tree symlink {}",
                                path.display()
                            )
                        })
                    }
                }
            }
        } else if safe_fs::mode_is_dir(&stat) {
            cleanup_deleted_tree_dir_at(
                views_fd.as_raw_fd(),
                &name_os,
                &path,
                dry_run,
                &mut report,
            )?;
        } else {
            tracing::warn!(
                path = %path.display(),
                "leaving unexpected non-directory entry under views/"
            );
        }
    }
    Ok(report)
}

/// Recursively remove a deleted tree's view directory using directory fds
/// anchored at `views_root`. Every child is inspected relative to its open
/// parent with `AT_SYMLINK_NOFOLLOW` and directories are opened with
/// `O_DIRECTORY|O_NOFOLLOW`, so a symlink swapped in at any level can never
/// redirect traversal or deletion outside the directory tree.
fn cleanup_deleted_tree_dir_at(
    parent_fd: RawFd,
    name: &OsStr,
    display: &Path,
    dry_run: bool,
    report: &mut MaterializeReport,
) -> Result<()> {
    let dir_fd = match safe_fs::openat_dir_nofollow(parent_fd, name) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err)
            if err.raw_os_error() == Some(libc::ELOOP)
                || err.raw_os_error() == Some(libc::ENOTDIR) =>
        {
            bail!(
                "refusing to clean stale view directory {}: path is a symlink or non-directory (symlinks are never followed)",
                display.display()
            );
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!("failed to open stale view directory {}", display.display())
            })
        }
    };

    let child_names = safe_fs::read_dir_names(dir_fd.as_raw_fd()).with_context(|| {
        format!(
            "failed to enumerate stale view directory {}",
            display.display()
        )
    })?;

    for child_name in child_names {
        let child_display = display.join(&child_name);
        let stat = match safe_fs::fstatat_nofollow(dir_fd.as_raw_fd(), &child_name) {
            Ok(stat) => stat,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to stat stale view path {}", child_display.display())
                })
            }
        };
        if safe_fs::mode_is_dir(&stat) {
            cleanup_deleted_tree_dir_at(
                dir_fd.as_raw_fd(),
                &child_name,
                &child_display,
                dry_run,
                report,
            )?;
        } else {
            report.unlinked += 1;
            if !dry_run {
                match safe_fs::unlinkat(dir_fd.as_raw_fd(), &child_name, false) {
                    Ok(()) => {}
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => {
                        return Err(err).with_context(|| {
                            format!(
                                "failed to unlink stale view entry {}",
                                child_display.display()
                            )
                        })
                    }
                }
            }
        }
    }

    report.dirs_removed += 1;
    if !dry_run {
        // Drop our directory handle before removing its name from the parent,
        // keeping the anchored parent descriptor alive.
        drop(dir_fd);
        match safe_fs::unlinkat(parent_fd, name, true) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err)
                if err.raw_os_error() == Some(libc::ENOTDIR)
                    || err.raw_os_error() == Some(libc::ELOOP) =>
            {
                bail!(
                    "refusing to remove stale view directory {}: path was replaced by a symlink or non-directory",
                    display.display()
                );
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to remove stale view directory {}",
                        display.display()
                    )
                })
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    // The CI environment has no portable independent mount point for a real
    // cross-device link failure, so the EXDEV and st_dev boundary conditions
    // are verified directly here rather than faking a mount.
    #[test]
    fn exdev_errno_maps_to_explicit_same_filesystem_error() {
        let err = std::io::Error::from_raw_os_error(libc::EXDEV);
        assert!(is_exdev_error(&err));
        let mapped = map_link_error(
            err,
            Path::new("/data/blobs/aa/bb/sha256-x"),
            Path::new("/data/views/main/file"),
        );
        let message = format!("{mapped:#}");
        assert!(
            message.contains("same filesystem") && message.contains("EXDEV"),
            "unexpected message: {message}"
        );
        assert!(message.contains("refusing to fall back to copying"));

        let other = std::io::Error::from_raw_os_error(libc::EACCES);
        assert!(!is_exdev_error(&other));
        let mapped_other = map_link_error(
            other,
            Path::new("/data/blobs/aa/bb/sha256-x"),
            Path::new("/data/views/main/file"),
        );
        let message = format!("{mapped_other:#}");
        assert!(
            !message.contains("same filesystem"),
            "unexpected message: {message}"
        );
    }

    #[test]
    fn different_st_dev_is_rejected_fail_closed() {
        let err = ensure_same_device(1, 2, Path::new("/data/views")).unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("same filesystem"),
            "unexpected message: {message}"
        );
        assert!(ensure_same_device(1, 1, Path::new("/data/views")).is_ok());
    }

    fn disk_dir_entry() -> DiskEntry {
        DiskEntry {
            kind: DiskKind::Dir,
            dev: 0,
            ino: 0,
            target: None,
        }
    }

    fn assert_no_temp_entries(dir: &Path) {
        let names: Vec<OsString> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(
            names
                .iter()
                .all(|name| !name.to_string_lossy().starts_with(".snowstor-materialize-")),
            "unexpected temporary entries in {}: {names:?}",
            dir.display()
        );
    }

    fn assert_outside_sentinels_intact(outside: &Path) {
        assert_eq!(
            fs::read(outside.join("sentinel.txt")).unwrap(),
            b"outside file sentinel"
        );
        assert_eq!(
            fs::read(outside.join("sentinel-dir/keep.txt")).unwrap(),
            b"outside dir sentinel"
        );
        assert!(outside.join("sentinel-dir").is_dir());
    }

    #[test]
    fn stale_directory_cleanup_fails_closed_when_parent_is_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(&tree_root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        fs::write(outside.join("victim.txt"), b"must survive").unwrap();
        fs::create_dir_all(outside.join("sub")).unwrap();
        fs::write(outside.join("sub/victim.txt"), b"must survive too").unwrap();
        let symlinked_parent = tree_root.join("parent");
        symlink(&outside, &symlinked_parent).unwrap();

        let expected = BTreeMap::new();
        let mut disk = BTreeMap::new();
        // Simulate a stale directory recorded during the scan whose parent was
        // replaced by a symlink before the bottom-up cleanup phase.
        disk.insert("parent/sub".to_string(), disk_dir_entry());

        let blobs_root = dir.path().join("blobs");
        fs::create_dir_all(&blobs_root).unwrap();
        let err = apply_tree(&blobs_root, &tree_root, &expected, &disk).unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("symlink") || message.contains("non-directory"),
            "unexpected error: {message}"
        );
        assert_outside_sentinels_intact(&outside);
        assert_eq!(
            fs::read(outside.join("victim.txt")).unwrap(),
            b"must survive"
        );
        assert_eq!(
            fs::read(outside.join("sub/victim.txt")).unwrap(),
            b"must survive too"
        );
        assert!(fs::symlink_metadata(&symlinked_parent)
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn stale_directory_cleanup_fails_closed_when_target_is_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(&tree_root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        let symlinked_target = tree_root.join("stale");
        symlink(&outside, &symlinked_target).unwrap();

        let expected = BTreeMap::new();
        let mut disk = BTreeMap::new();
        disk.insert("stale".to_string(), disk_dir_entry());

        let blobs_root = dir.path().join("blobs");
        fs::create_dir_all(&blobs_root).unwrap();
        let err = apply_tree(&blobs_root, &tree_root, &expected, &disk).unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("symlink") || message.contains("non-directory"),
            "unexpected error: {message}"
        );
        assert_outside_sentinels_intact(&outside);
        assert!(fs::symlink_metadata(&symlinked_target)
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn deleted_tree_cleanup_fails_closed_when_directory_is_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let views = dir.path().join("views");
        fs::create_dir_all(&views).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        let symlinked_tree = views.join("gone");
        symlink(&outside, &symlinked_tree).unwrap();

        let views_fd = safe_fs::open_dir_nofollow(&views).unwrap();
        let mut report = MaterializeReport::default();
        let err = cleanup_deleted_tree_dir_at(
            views_fd.as_raw_fd(),
            OsStr::new("gone"),
            &symlinked_tree,
            false,
            &mut report,
        )
        .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("symlink") || message.contains("non-directory"),
            "unexpected error: {message}"
        );
        assert_outside_sentinels_intact(&outside);
        assert!(fs::symlink_metadata(&symlinked_tree)
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn deleted_tree_cleanup_unlinks_symlinked_parent_without_following_it() {
        let dir = tempfile::tempdir().unwrap();
        let views = dir.path().join("views");
        let gone = views.join("gone");
        fs::create_dir_all(&gone).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        symlink(&outside, gone.join("sub")).unwrap();

        let views_fd = safe_fs::open_dir_nofollow(&views).unwrap();
        let mut report = MaterializeReport::default();
        cleanup_deleted_tree_dir_at(
            views_fd.as_raw_fd(),
            OsStr::new("gone"),
            &gone,
            false,
            &mut report,
        )
        .unwrap();
        assert_eq!(report.unlinked, 1);
        assert_eq!(report.dirs_removed, 1);
        assert!(!gone.exists());
        assert_outside_sentinels_intact(&outside);
    }

    #[test]
    fn stale_leaf_cleanup_fails_closed_when_parent_is_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(&tree_root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        fs::write(outside.join("victim.txt"), b"outside victim").unwrap();
        symlink(&outside, tree_root.join("parent")).unwrap();

        let expected = BTreeMap::new();
        let mut disk = BTreeMap::new();
        // Simulate a stale leaf recorded during the scan whose parent was
        // replaced by a symlink before the unlink phase.
        disk.insert(
            "parent/victim.txt".to_string(),
            DiskEntry {
                kind: DiskKind::File,
                dev: 0,
                ino: 0,
                target: None,
            },
        );

        let blobs_root = dir.path().join("blobs");
        fs::create_dir_all(&blobs_root).unwrap();
        let err = apply_tree(&blobs_root, &tree_root, &expected, &disk).unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("symlink") || message.contains("non-directory"),
            "unexpected error: {message}"
        );
        assert_outside_sentinels_intact(&outside);
        assert_eq!(
            fs::read(outside.join("victim.txt")).unwrap(),
            b"outside victim"
        );
        assert!(fs::symlink_metadata(tree_root.join("parent"))
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn stale_leaf_cleanup_unlinks_symlink_without_touching_target() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(&tree_root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        symlink(&outside, tree_root.join("stale-link")).unwrap();

        let expected = BTreeMap::new();
        let mut disk = BTreeMap::new();
        disk.insert(
            "stale-link".to_string(),
            DiskEntry {
                kind: DiskKind::Symlink,
                dev: 0,
                ino: 0,
                target: Some(outside.clone()),
            },
        );

        let blobs_root = dir.path().join("blobs");
        fs::create_dir_all(&blobs_root).unwrap();
        apply_tree(&blobs_root, &tree_root, &expected, &disk).unwrap();
        assert!(fs::symlink_metadata(tree_root.join("stale-link")).is_err());
        assert_outside_sentinels_intact(&outside);
    }

    #[test]
    fn projected_leaf_rejects_symlinked_parent_and_preserves_sentinels() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(&tree_root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        let blobs_root = dir.path().join("blobs");
        let blob = blobs_root.join("aa/bb/blob.bin");
        fs::create_dir_all(blob.parent().unwrap()).unwrap();
        fs::write(&blob, b"blob content").unwrap();
        let symlinked_parent = tree_root.join("escape");
        symlink(&outside, &symlinked_parent).unwrap();

        let tree_root_fd = safe_fs::open_dir_nofollow(&tree_root).unwrap();
        let blobs_root_fd = safe_fs::open_dir_nofollow(&blobs_root).unwrap();

        let err = apply_file_in_tree(
            tree_root_fd.as_raw_fd(),
            &tree_root,
            "escape/file.txt",
            &blob,
            blobs_root_fd.as_raw_fd(),
            &blobs_root,
        )
        .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("symlink") || message.contains("non-directory"),
            "unexpected error: {message}"
        );

        let err = apply_symlink_in_tree(
            tree_root_fd.as_raw_fd(),
            &tree_root,
            "escape/link.txt",
            "target.txt",
        )
        .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("symlink") || message.contains("non-directory"),
            "unexpected error: {message}"
        );

        assert!(!outside.join("file.txt").exists());
        assert!(!outside.join("link.txt").exists());
        assert_outside_sentinels_intact(&outside);
        assert!(fs::symlink_metadata(&symlinked_parent)
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn projected_leaves_replace_symlinks_without_touching_targets() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(&tree_root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        let blobs_root = dir.path().join("blobs");
        let blob = blobs_root.join("aa/bb/blob.bin");
        fs::create_dir_all(blob.parent().unwrap()).unwrap();
        fs::write(&blob, b"blob content").unwrap();

        symlink(outside.join("sentinel.txt"), tree_root.join("replace.txt")).unwrap();
        symlink(
            outside.join("sentinel.txt"),
            tree_root.join("retarget-link"),
        )
        .unwrap();

        let tree_root_fd = safe_fs::open_dir_nofollow(&tree_root).unwrap();
        let blobs_root_fd = safe_fs::open_dir_nofollow(&blobs_root).unwrap();
        apply_file_in_tree(
            tree_root_fd.as_raw_fd(),
            &tree_root,
            "replace.txt",
            &blob,
            blobs_root_fd.as_raw_fd(),
            &blobs_root,
        )
        .unwrap();
        apply_symlink_in_tree(
            tree_root_fd.as_raw_fd(),
            &tree_root,
            "retarget-link",
            "new-target.txt",
        )
        .unwrap();

        let replaced = fs::symlink_metadata(tree_root.join("replace.txt")).unwrap();
        assert!(replaced.file_type().is_file());
        assert_eq!(replaced.ino(), fs::symlink_metadata(&blob).unwrap().ino());
        assert_eq!(
            fs::read(tree_root.join("replace.txt")).unwrap(),
            b"blob content"
        );
        assert_eq!(
            fs::read_link(tree_root.join("retarget-link")).unwrap(),
            PathBuf::from("new-target.txt")
        );
        assert_outside_sentinels_intact(&outside);
    }

    #[test]
    fn projected_leaf_rejects_symlinked_blob_parent_and_preserves_sentinels() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(&tree_root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        let blobs_root = dir.path().join("blobs");
        fs::create_dir_all(blobs_root.join("aa")).unwrap();
        // A concurrent replacement turns the blob parent directory into a
        // symlink pointing outside the blob store.
        symlink(&outside, blobs_root.join("aa/bb")).unwrap();
        let blob = blobs_root.join("aa/bb/sha256-outside");

        let tree_root_fd = safe_fs::open_dir_nofollow(&tree_root).unwrap();
        let blobs_root_fd = safe_fs::open_dir_nofollow(&blobs_root).unwrap();
        let err = apply_file_in_tree(
            tree_root_fd.as_raw_fd(),
            &tree_root,
            "docs/projected.txt",
            &blob,
            blobs_root_fd.as_raw_fd(),
            &blobs_root,
        )
        .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("symlink") || message.contains("non-directory"),
            "unexpected error: {message}"
        );
        assert!(!tree_root.join("docs/projected.txt").exists());
        assert!(!tree_root.join("docs/projected.txt").is_symlink());
        assert_outside_sentinels_intact(&outside);
        assert!(fs::symlink_metadata(blobs_root.join("aa/bb"))
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn apply_file_at_fails_closed_on_non_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(tree_root.join("blocked")).unwrap();
        let sentinel = tree_root.join("blocked/sentinel.txt");
        fs::write(&sentinel, b"blocked dir sentinel").unwrap();
        let blobs_root = dir.path().join("blobs");
        let blob = blobs_root.join("aa/bb/sha256-blob");
        fs::create_dir_all(blob.parent().unwrap()).unwrap();
        fs::write(&blob, b"blob content").unwrap();

        let tree_root_fd = safe_fs::open_dir_nofollow(&tree_root).unwrap();
        let blobs_root_fd = safe_fs::open_dir_nofollow(&blobs_root).unwrap();
        let err = apply_file_at(
            tree_root_fd.as_raw_fd(),
            OsStr::new("blocked"),
            &tree_root,
            "blocked",
            &blob,
            blobs_root_fd.as_raw_fd(),
            &blobs_root,
        )
        .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("not empty") || message.contains("fail-closed"),
            "unexpected error: {message}"
        );
        assert!(fs::symlink_metadata(tree_root.join("blocked"))
            .unwrap()
            .file_type()
            .is_dir());
        assert_eq!(fs::read(&sentinel).unwrap(), b"blocked dir sentinel");
        let names: Vec<OsString> = fs::read_dir(tree_root.join("blocked"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![OsString::from("sentinel.txt")]);
        assert_no_temp_entries(&tree_root);
    }

    #[test]
    fn apply_symlink_at_fails_closed_on_non_empty_directory() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(tree_root.join("blocked")).unwrap();
        let sentinel = tree_root.join("blocked/sentinel.txt");
        fs::write(&sentinel, b"blocked dir sentinel").unwrap();

        let tree_root_fd = safe_fs::open_dir_nofollow(&tree_root).unwrap();
        let err = apply_symlink_at(
            tree_root_fd.as_raw_fd(),
            OsStr::new("blocked"),
            &tree_root,
            "blocked",
            "target.txt",
        )
        .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("not empty") || message.contains("fail-closed"),
            "unexpected error: {message}"
        );
        assert!(fs::symlink_metadata(tree_root.join("blocked"))
            .unwrap()
            .file_type()
            .is_dir());
        assert_eq!(fs::read(&sentinel).unwrap(), b"blocked dir sentinel");
        let names: Vec<OsString> = fs::read_dir(tree_root.join("blocked"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![OsString::from("sentinel.txt")]);
        assert_no_temp_entries(&tree_root);
    }

    #[test]
    fn projected_leaf_rejects_symlinked_blob_leaf_and_preserves_sentinels() {
        let dir = tempfile::tempdir().unwrap();
        let tree_root = dir.path().join("views/main");
        fs::create_dir_all(&tree_root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("sentinel-dir")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside file sentinel").unwrap();
        fs::write(
            outside.join("sentinel-dir/keep.txt"),
            b"outside dir sentinel",
        )
        .unwrap();
        let blobs_root = dir.path().join("blobs");
        fs::create_dir_all(blobs_root.join("aa/bb")).unwrap();
        let blob = blobs_root.join("aa/bb/sha256-outside");
        symlink(outside.join("sentinel.txt"), &blob).unwrap();

        let tree_root_fd = safe_fs::open_dir_nofollow(&tree_root).unwrap();
        let blobs_root_fd = safe_fs::open_dir_nofollow(&blobs_root).unwrap();
        let err = apply_file_in_tree(
            tree_root_fd.as_raw_fd(),
            &tree_root,
            "docs/projected.txt",
            &blob,
            blobs_root_fd.as_raw_fd(),
            &blobs_root,
        )
        .unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("symlink") || message.contains("non-directory"),
            "unexpected error: {message}"
        );
        assert!(!tree_root.join("docs/projected.txt").exists());
        assert_outside_sentinels_intact(&outside);
        assert!(fs::symlink_metadata(&blob)
            .unwrap()
            .file_type()
            .is_symlink());
    }
}
