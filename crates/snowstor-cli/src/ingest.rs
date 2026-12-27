//! Local directory ingester for Syncthing dropzone and mirror sources.
//!
//! The ingester walks each configured source directory without following
//! symlinks, applies the hard-coded Syncthing/OS ignore rules, computes
//! SHA-256 digests in a streaming fashion, stages blobs through
//! [`LocalFsBlobStore`], flushes each batch with one `syncfs` and one SQLite
//! transaction, and only deletes dropzone source files after the SQLite batch
//! commit succeeds.

use std::ffi::OsString;
use std::fs;
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use sha2::{Digest, Sha256};
use snowstor_core::{
    is_ignored_path, AppConfig, BlobHash, EntityKind, EntityMeta, HashAlgorithm, SourceConfig,
    SourceMode,
};
use snowstor_db::{IngestBatchItem, IngestClueInput, MetaDb};
use snowstor_storage::{LocalFsBlobStore, LocalIngestOptions};
use tokio::io::AsyncReadExt;

use crate::materialize::materialize_tree;
use crate::safe_fs;

/// Per-source ingestion counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceIngestReport {
    /// Configured source id.
    pub source_id: String,
    /// Target tree name.
    pub tree: String,
    /// Number of non-ignored entries scanned (files, symlinks, directories).
    pub scanned: usize,
    /// Number of ignored entries skipped during the scan.
    pub skipped_ignored: usize,
    /// Number of dropzone files/symlinks skipped because of the cooldown.
    pub skipped_cooldown: usize,
    /// Number of mirror files skipped because `(size, mtime)` was unchanged.
    pub skipped_unchanged: usize,
    /// Number of mirror directories/symlinks skipped because their metadata matched.
    pub skipped_unchanged_entries: usize,
    /// Number of file entries committed.
    pub files_ingested: usize,
    /// Number of symlink entries committed.
    pub symlinks_ingested: usize,
    /// Number of directory/group entries committed.
    pub directories_ingested: usize,
    /// Number of committed batches.
    pub batches: usize,
    /// Number of filesystem `syncfs` calls issued (one per batch).
    pub syncfs_calls: usize,
    /// Number of SQLite batch transactions committed (one per batch).
    pub transactions: usize,
}

impl SourceIngestReport {
    /// Total entries committed across files, symlinks, and directories.
    pub fn total_ingested(&self) -> usize {
        self.files_ingested + self.symlinks_ingested + self.directories_ingested
    }
}

/// Aggregate report for all configured sources.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestReport {
    /// Per-source reports in configuration order.
    pub sources: Vec<SourceIngestReport>,
}

impl IngestReport {
    /// Sum of committed entries across all sources.
    pub fn total_ingested(&self) -> usize {
        self.sources
            .iter()
            .map(SourceIngestReport::total_ingested)
            .sum()
    }

    /// Sum of committed file entries across all sources.
    pub fn total_files_ingested(&self) -> usize {
        self.sources
            .iter()
            .map(|source| source.files_ingested)
            .sum()
    }
}

struct ScannedEntry {
    rel_path: String,
    abs_path: PathBuf,
    kind: EntityKind,
    meta: EntityMeta,
    meta_json: String,
    size: u64,
    mtime: DateTime<Utc>,
    fingerprint: SourceFingerprint,
}

/// Identity of a source file/symlink at scan time, re-checked before unlink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SourceFingerprint {
    dev: u64,
    ino: u64,
    size: u64,
    mtime_secs: i64,
    mtime_nanos: i64,
}

impl SourceFingerprint {
    fn from_stat(stat: &libc::stat) -> Self {
        Self {
            dev: stat.st_dev,
            ino: stat.st_ino,
            size: stat.st_size as u64,
            mtime_secs: stat.st_mtime,
            mtime_nanos: stat.st_mtime_nsec,
        }
    }
}

#[derive(Debug, Clone)]
struct PendingDelete {
    path: PathBuf,
    fingerprint: SourceFingerprint,
}

#[derive(Default)]
struct BatchState {
    items: Vec<IngestBatchItem>,
    deletes: Vec<PendingDelete>,
    bytes: u64,
}

enum UnlinkOutcome {
    Removed,
    Missing,
    Changed,
}

/// Convert a [`SystemTime`] to canonical UTC RFC 3339 nanosecond text.
pub fn system_time_to_rfc3339(time: SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339_opts(SecondsFormat::Nanos, true)
}

/// Convert a [`SystemTime`] to a UTC [`DateTime`].
pub fn system_time_to_utc(time: SystemTime) -> DateTime<Utc> {
    DateTime::<Utc>::from(time)
}

fn meta_from_parts(
    mtime: DateTime<Utc>,
    mode: u32,
    uid: u32,
    gid: u32,
    symlink_target: Option<String>,
) -> EntityMeta {
    EntityMeta {
        mtime: mtime.to_rfc3339_opts(SecondsFormat::Nanos, true),
        mode: mode & 0o7777,
        uid: Some(uid),
        gid: Some(gid),
        symlink_target,
    }
}

fn utc_from_stat(stat: &libc::stat) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp(stat.st_mtime, stat.st_mtime_nsec as u32)
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
}

fn entity_meta_from_stat(stat: &libc::stat, symlink_target: Option<String>) -> EntityMeta {
    meta_from_parts(
        utc_from_stat(stat),
        stat.st_mode,
        stat.st_uid,
        stat.st_gid,
        symlink_target,
    )
}

/// Build validated entity metadata from POSIX filesystem metadata.
pub fn entity_meta_from_metadata(
    meta: &fs::Metadata,
    symlink_target: Option<String>,
) -> EntityMeta {
    let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    meta_from_parts(
        system_time_to_utc(modified),
        meta.permissions().mode(),
        meta.uid(),
        meta.gid(),
        symlink_target,
    )
}

/// Stream a local file through SHA-256 and return its blob hash and byte size.
pub async fn compute_sha256_file(path: &Path) -> Result<(BlobHash, u64)> {
    let mut file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("failed to open {} for hashing", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 64 * 1024];
    let mut size = 0u64;
    loop {
        let read = file
            .read(&mut buffer)
            .await
            .with_context(|| format!("failed to read {} while hashing", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }
    let digest = hex::encode(hasher.finalize());
    let hash = BlobHash::new(HashAlgorithm::Sha256, &digest)?;
    Ok((hash, size))
}

fn scan_source(source: &SourceConfig) -> Result<(Vec<ScannedEntry>, usize)> {
    let root_fd = match safe_fs::open_dir_nofollow(&source.path) {
        Ok(fd) => fd,
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => bail!(
            "source path {} for source {} is a symlink; refusing to follow it",
            source.path.display(),
            source.id
        ),
        Err(err) if err.raw_os_error() == Some(libc::ENOTDIR) => bail!(
            "source path {} for source {} is not a directory",
            source.path.display(),
            source.id
        ),
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "failed to open source path {} for source {}",
                    source.path.display(),
                    source.id
                )
            })
        }
    };

    let mut entries = Vec::new();
    let mut ignored = 0usize;
    walk_source_at(
        &source.path,
        root_fd.as_raw_fd(),
        Path::new(""),
        &mut entries,
        &mut ignored,
    )?;
    Ok((entries, ignored))
}

/// Walk a source directory using directory descriptors anchored at the source
/// root. Every component is opened with `O_DIRECTORY|O_NOFOLLOW` and every
/// entry is inspected with `fstatat(AT_SYMLINK_NOFOLLOW)`/`readlinkat`, so a
/// concurrent symlink swap can never redirect the scan outside the source.
fn walk_source_at(
    root: &Path,
    dir_fd: RawFd,
    rel_dir: &Path,
    entries: &mut Vec<ScannedEntry>,
    ignored: &mut usize,
) -> Result<()> {
    let dir_display = if rel_dir.as_os_str().is_empty() {
        root.to_path_buf()
    } else {
        root.join(rel_dir)
    };
    let names = safe_fs::read_dir_names(dir_fd)
        .with_context(|| format!("failed to read directory {}", dir_display.display()))?;

    for name in names {
        let child_rel = rel_dir.join(&name);
        if is_ignored_path(&child_rel) {
            *ignored += 1;
            continue;
        }
        let rel_path = child_rel
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 relative path: {}", child_rel.display()))?
            .replace(std::path::MAIN_SEPARATOR, "/");
        let abs_path = root.join(&child_rel);
        let stat = match safe_fs::fstatat_nofollow(dir_fd, &name) {
            Ok(stat) => stat,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("failed to stat {}", abs_path.display()))
            }
        };

        if safe_fs::mode_is_dir(&stat) {
            let child_fd = match safe_fs::openat_dir_nofollow(dir_fd, &name) {
                Ok(fd) => fd,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err)
                    if err.raw_os_error() == Some(libc::ELOOP)
                        || err.raw_os_error() == Some(libc::ENOTDIR) =>
                {
                    bail!(
                        "refusing to traverse source path {}: entry changed to a symlink or non-directory during scan",
                        abs_path.display()
                    );
                }
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("failed to open directory {}", abs_path.display())
                    })
                }
            };
            let dir_stat = safe_fs::fstat_fd(child_fd.as_raw_fd())
                .with_context(|| format!("failed to stat directory {}", abs_path.display()))?;
            let meta = entity_meta_from_stat(&dir_stat, None);
            meta.validate(EntityKind::Group)?;
            let meta_json = meta.to_json()?;
            entries.push(ScannedEntry {
                rel_path: rel_path.clone(),
                abs_path: abs_path.clone(),
                kind: EntityKind::Group,
                meta,
                meta_json,
                size: 0,
                mtime: utc_from_stat(&dir_stat),
                fingerprint: SourceFingerprint::from_stat(&dir_stat),
            });
            walk_source_at(root, child_fd.as_raw_fd(), &child_rel, entries, ignored)?;
        } else if safe_fs::mode_is_file(&stat) {
            let meta = entity_meta_from_stat(&stat, None);
            meta.validate(EntityKind::File)?;
            let meta_json = meta.to_json()?;
            entries.push(ScannedEntry {
                rel_path,
                abs_path,
                kind: EntityKind::File,
                meta,
                meta_json,
                size: stat.st_size as u64,
                mtime: utc_from_stat(&stat),
                fingerprint: SourceFingerprint::from_stat(&stat),
            });
        } else if safe_fs::mode_is_symlink(&stat) {
            let target_os = safe_fs::readlinkat(dir_fd, &name)
                .with_context(|| format!("failed to read symlink {}", abs_path.display()))?;
            let target = target_os.into_string().map_err(|_| {
                anyhow!(
                    "non-UTF-8 symlink target for {} is not supported",
                    abs_path.display()
                )
            })?;
            let meta = entity_meta_from_stat(&stat, Some(target));
            meta.validate(EntityKind::Symlink)?;
            let meta_json = meta.to_json()?;
            entries.push(ScannedEntry {
                rel_path,
                abs_path,
                kind: EntityKind::Symlink,
                meta,
                meta_json,
                size: 0,
                mtime: utc_from_stat(&stat),
                fingerprint: SourceFingerprint::from_stat(&stat),
            });
        }
        // Sockets, FIFOs, and device nodes are intentionally ignored.
    }
    Ok(())
}

/// Open a source file relative to the source root without following any
/// symlink. Returns `Ok(None)` if the file (or a parent directory) vanished.
fn open_source_file_at(
    root: &Path,
    rel_path: &str,
) -> Result<Option<(OwnedFd, SourceFingerprint)>> {
    let mut components: Vec<OsString> = Vec::new();
    for component in Path::new(rel_path).components() {
        match component {
            std::path::Component::Normal(name) => components.push(name.to_os_string()),
            _ => bail!("refusing to read source path with unexpected components: {rel_path}"),
        }
    }
    let leaf = components
        .pop()
        .ok_or_else(|| anyhow!("refusing to read source path without a file name: {rel_path}"))?;
    let display = root.join(rel_path);
    let root_fd = safe_fs::open_dir_nofollow(root)
        .with_context(|| format!("failed to open source root {} for reading", root.display()))?;
    let mut current = root_fd;
    for name in &components {
        current = match safe_fs::openat_dir_nofollow(current.as_raw_fd(), name) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
            Err(err)
                if err.raw_os_error() == Some(libc::ELOOP)
                    || err.raw_os_error() == Some(libc::ENOTDIR) =>
            {
                bail!(
                    "refusing to read source path {}: parent component {:?} is a symlink or non-directory (symlinks are never followed)",
                    display.display(),
                    name.to_string_lossy()
                );
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to open source parent directory while reading {}",
                        display.display()
                    )
                })
            }
        };
    }
    let file = match safe_fs::openat_file_nofollow(current.as_raw_fd(), &leaf) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) if err.raw_os_error() == Some(libc::ELOOP) => {
            bail!(
                "refusing to read source path {}: entry is a symlink (symlinks are never followed)",
                display.display()
            );
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "failed to open source file {} for reading",
                    display.display()
                )
            })
        }
    };
    let stat = safe_fs::fstat_fd(file.as_raw_fd()).with_context(|| {
        format!(
            "failed to stat source file {} for reading",
            display.display()
        )
    })?;
    if !safe_fs::mode_is_file(&stat) {
        bail!(
            "refusing to read source path {}: entry is not a regular file",
            display.display()
        );
    }
    Ok(Some((file, SourceFingerprint::from_stat(&stat))))
}

/// Path that re-opens the exact inode pinned by `fd` for async readers.
#[cfg(target_os = "linux")]
fn pinned_fd_path(fd: RawFd) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{fd}"))
}

#[cfg(not(target_os = "linux"))]
fn pinned_fd_path(fd: RawFd) -> PathBuf {
    PathBuf::from(format!("/dev/fd/{fd}"))
}

fn is_stable(mtime: DateTime<Utc>, now: DateTime<Utc>, cooldown_secs: u64) -> bool {
    if cooldown_secs == 0 {
        return true;
    }
    let cooldown = ChronoDuration::seconds(cooldown_secs.min(i64::MAX as u64) as i64);
    now.signed_duration_since(mtime) >= cooldown
}

fn existing_entity_matches(
    db: &MetaDb,
    tree: &str,
    virtual_path: &str,
    kind: EntityKind,
    meta: &EntityMeta,
) -> Result<bool> {
    let Some(entry) = db.get_tree_entry(tree, virtual_path)? else {
        return Ok(false);
    };
    let Some(entity_id) = entry.entity_id else {
        return Ok(false);
    };
    let Some(entity) = db.get_entity(&entity_id)? else {
        return Ok(false);
    };
    Ok(entity.kind == kind && entity.meta == *meta)
}

static QUARANTINE_COUNTER: AtomicU64 = AtomicU64::new(0);

fn unique_quarantine_name() -> OsString {
    let counter = QUARANTINE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    OsString::from(format!(
        ".snowstor-unlink-{}-{}-{}.tmp",
        std::process::id(),
        nanos,
        counter
    ))
}

/// Re-check a queued dropzone source fingerprint and unlink it only if it is
/// unchanged. Every step is anchored to directory fds opened relative to
/// `root` with `O_DIRECTORY|O_NOFOLLOW`. The leaf is first atomically renamed
/// to a private quarantine name (`renameat2(RENAME_NOREPLACE)`), the
/// fingerprint is verified on that quarantined inode with
/// `fstatat(AT_SYMLINK_NOFOLLOW)`, and only the quarantine name is unlinked.
/// A concurrent swap of the original leaf name can therefore never be
/// deleted, and a mismatch restores the quarantined entry without overwriting
/// any newly created entry at the original name.
fn unlink_source_if_unchanged(
    root: &Path,
    path: &Path,
    expected: &SourceFingerprint,
) -> Result<UnlinkOutcome> {
    unlink_source_if_unchanged_with_hook(root, path, expected, None)
}

fn unlink_source_if_unchanged_with_hook(
    root: &Path,
    path: &Path,
    expected: &SourceFingerprint,
    after_quarantine: Option<&mut dyn FnMut(&Path)>,
) -> Result<UnlinkOutcome> {
    let rel = path.strip_prefix(root).map_err(|_| {
        anyhow!(
            "refusing to unlink source path {} outside source root {}",
            path.display(),
            root.display()
        )
    })?;
    let mut components: Vec<OsString> = Vec::new();
    for component in rel.components() {
        match component {
            std::path::Component::Normal(name) => components.push(name.to_os_string()),
            _ => bail!(
                "refusing to unlink source path with unexpected components: {}",
                path.display()
            ),
        }
    }
    let leaf = components.pop().ok_or_else(|| {
        anyhow!(
            "refusing to unlink source path without a file name: {}",
            path.display()
        )
    })?;
    let root_fd = safe_fs::open_dir_nofollow(root).with_context(|| {
        format!(
            "failed to open dropzone source root {} for unlink",
            root.display()
        )
    })?;
    let mut current = root_fd;
    for name in &components {
        current = match safe_fs::openat_dir_nofollow(current.as_raw_fd(), name) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(UnlinkOutcome::Missing),
            Err(err)
                if err.raw_os_error() == Some(libc::ELOOP)
                    || err.raw_os_error() == Some(libc::ENOTDIR) =>
            {
                bail!(
                    "refusing to unlink source path {}: parent component {:?} is a symlink or non-directory (symlinks are never followed)",
                    path.display(),
                    name.to_string_lossy()
                );
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to open source parent directory while unlinking {}",
                        path.display()
                    )
                })
            }
        };
    }

    let mut quarantine_name: Option<OsString> = None;
    for _ in 0..16 {
        let candidate = unique_quarantine_name();
        match safe_fs::renameat2_noreplace(
            current.as_raw_fd(),
            &leaf,
            current.as_raw_fd(),
            &candidate,
        ) {
            Ok(()) => {
                quarantine_name = Some(candidate);
                break;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(UnlinkOutcome::Missing),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to quarantine source {} before unlink",
                        path.display()
                    )
                })
            }
        }
    }
    let Some(quarantine) = quarantine_name else {
        bail!(
            "failed to allocate a quarantine name for source {}",
            path.display()
        );
    };

    if let Some(callback) = after_quarantine {
        callback(path);
    }

    let stat = match safe_fs::fstatat_nofollow(current.as_raw_fd(), &quarantine) {
        Ok(stat) => stat,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(UnlinkOutcome::Missing),
        Err(err) => {
            let _ = safe_fs::renameat2_noreplace(
                current.as_raw_fd(),
                &quarantine,
                current.as_raw_fd(),
                &leaf,
            );
            return Err(err).with_context(|| {
                format!(
                    "failed to re-stat quarantined source {} before unlink",
                    path.display()
                )
            });
        }
    };
    if SourceFingerprint::from_stat(&stat) != *expected {
        return match safe_fs::renameat2_noreplace(
            current.as_raw_fd(),
            &quarantine,
            current.as_raw_fd(),
            &leaf,
        ) {
            Ok(()) => Ok(UnlinkOutcome::Changed),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                tracing::warn!(
                    path = %path.display(),
                    quarantine = %quarantine.to_string_lossy(),
                    "source changed and its original name was recreated concurrently; leaving the changed entry quarantined"
                );
                Ok(UnlinkOutcome::Changed)
            }
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(UnlinkOutcome::Changed),
            Err(err) => Err(err).with_context(|| {
                format!(
                    "failed to restore changed source {} from quarantine",
                    path.display()
                )
            }),
        };
    }
    match safe_fs::unlinkat(current.as_raw_fd(), &quarantine, false) {
        Ok(()) => Ok(UnlinkOutcome::Removed),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(UnlinkOutcome::Missing),
        Err(err) if err.raw_os_error() == Some(libc::EISDIR) => bail!(
            "refusing to unlink source path {}: path became a directory",
            path.display()
        ),
        Err(err) => Err(err).with_context(|| {
            format!(
                "failed to delete committed dropzone source file {}",
                path.display()
            )
        }),
    }
}

fn cleanup_empty_ancestors(root: &Path, start_parent: Option<&Path>) {
    let Some(start_parent) = start_parent else {
        return;
    };
    if start_parent == root || !start_parent.starts_with(root) {
        return;
    }
    let rel = match start_parent.strip_prefix(root) {
        Ok(rel) => rel,
        Err(_) => return,
    };
    if rel.as_os_str().is_empty() {
        return;
    }
    let root_fd = match safe_fs::open_dir_nofollow(root) {
        Ok(fd) => fd,
        Err(err) => {
            tracing::warn!(
                path = %root.display(),
                error = %err,
                "failed to open dropzone root for empty-directory cleanup"
            );
            return;
        }
    };

    let mut components: Vec<OsString> = Vec::new();
    for component in rel.components() {
        match component {
            std::path::Component::Normal(name) => components.push(name.to_os_string()),
            _ => {
                tracing::warn!(
                    path = %start_parent.display(),
                    "refusing to clean dropzone directories with unexpected path components"
                );
                return;
            }
        }
    }

    // Walk the parent chain with openat(O_DIRECTORY|O_NOFOLLOW), keeping each
    // already-open parent fd so removal is relative to a verified directory
    // inode rather than a re-resolved path.
    let mut chain: Vec<(std::os::fd::OwnedFd, OsString)> = Vec::new();
    let mut current = root_fd;
    for name in components {
        let next = match safe_fs::openat_dir_nofollow(current.as_raw_fd(), &name) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound => return,
            Err(err)
                if err.raw_os_error() == Some(libc::ELOOP)
                    || err.raw_os_error() == Some(libc::ENOTDIR) =>
            {
                tracing::warn!(
                    path = %start_parent.display(),
                    component = %name.to_string_lossy(),
                    "refusing to clean empty dropzone directories through a symlinked or non-directory parent"
                );
                return;
            }
            Err(err) => {
                tracing::warn!(
                    path = %start_parent.display(),
                    error = %err,
                    "failed to open dropzone directory for cleanup"
                );
                return;
            }
        };
        chain.push((current, name));
        current = next;
    }
    drop(current);

    while let Some((parent_fd, name)) = chain.pop() {
        match safe_fs::unlinkat(parent_fd.as_raw_fd(), &name, true) {
            Ok(()) => {}
            Err(err)
                if err.raw_os_error() == Some(libc::ENOTEMPTY)
                    || err.raw_os_error() == Some(libc::EEXIST) =>
            {
                break;
            }
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err)
                if err.raw_os_error() == Some(libc::ENOTDIR)
                    || err.raw_os_error() == Some(libc::ELOOP) =>
            {
                tracing::warn!(
                    path = %start_parent.display(),
                    component = %name.to_string_lossy(),
                    "refusing to remove dropzone directory that is now a symlink or non-directory"
                );
                break;
            }
            Err(err) => {
                tracing::warn!(
                    path = %root.join(&name).display(),
                    error = %err,
                    "failed to remove empty dropzone directory"
                );
                break;
            }
        }
    }
}

async fn flush_batch<F: FnMut(&Path)>(
    source: &SourceConfig,
    db: &MetaDb,
    store: &LocalFsBlobStore,
    state: &mut BatchState,
    report: &mut SourceIngestReport,
    mut before_unlink: Option<&mut F>,
) -> Result<()> {
    if state.items.is_empty() {
        return Ok(());
    }
    store
        .sync_filesystem()
        .with_context(|| format!("syncfs failed for source {}", source.id))?;
    report.syncfs_calls += 1;

    let items = std::mem::take(&mut state.items);
    db.ingest_batch(&items)
        .with_context(|| format!("SQLite batch ingest failed for source {}", source.id))?;
    report.transactions += 1;
    report.batches += 1;
    for item in &items {
        match item.kind {
            EntityKind::File => report.files_ingested += 1,
            EntityKind::Symlink => report.symlinks_ingested += 1,
            EntityKind::Group => report.directories_ingested += 1,
        }
    }

    // Project the tree after the SQLite transaction commits and before any
    // dropzone source file is deleted. If materialization fails, the deletes
    // are intentionally left undrained and the source files are preserved for
    // the next scan pass.
    materialize_tree(db, store, &source.tree, false).with_context(|| {
        format!(
            "incremental materialize failed for tree '{}' after batch commit for source {}",
            source.tree, source.id
        )
    })?;

    if source.mode == SourceMode::Dropzone {
        for delete in state.deletes.drain(..) {
            if let Some(callback) = before_unlink.as_deref_mut() {
                callback(&delete.path);
            }
            match unlink_source_if_unchanged(&source.path, &delete.path, &delete.fingerprint) {
                Ok(UnlinkOutcome::Removed) => {
                    cleanup_empty_ancestors(&source.path, delete.path.parent());
                }
                Ok(UnlinkOutcome::Changed) => {
                    tracing::warn!(
                        path = %delete.path.display(),
                        "source fingerprint (dev, ino, size, mtime) changed since scan; refusing to delete, leaving it for the next scan"
                    );
                }
                Ok(UnlinkOutcome::Missing) => {
                    tracing::warn!(
                        path = %delete.path.display(),
                        "source disappeared before unlink; skipping deletion"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        path = %delete.path.display(),
                        error = %err,
                        "failed to re-stat source before unlink; refusing to delete"
                    );
                }
            }
        }
    } else {
        state.deletes.clear();
    }
    state.bytes = 0;
    Ok(())
}

/// Ingest a single configured source.
pub async fn ingest_source(
    source: &SourceConfig,
    db: &MetaDb,
    store: &LocalFsBlobStore,
    stop: Option<&AtomicBool>,
) -> Result<SourceIngestReport> {
    ingest_source_impl::<fn(&Path)>(source, db, store, stop, None).await
}

/// Test seam: ingest a single source while invoking `hook` for each queued
/// dropzone deletion after the batch commit/materialize and before the
/// pre-unlink fingerprint check.
#[doc(hidden)]
pub async fn ingest_source_with_before_unlink_hook<F>(
    source: &SourceConfig,
    db: &MetaDb,
    store: &LocalFsBlobStore,
    mut hook: F,
) -> Result<SourceIngestReport>
where
    F: FnMut(&Path),
{
    ingest_source_impl(source, db, store, None, Some(&mut hook)).await
}

async fn ingest_source_impl<F: FnMut(&Path)>(
    source: &SourceConfig,
    db: &MetaDb,
    store: &LocalFsBlobStore,
    stop: Option<&AtomicBool>,
    mut before_unlink: Option<&mut F>,
) -> Result<SourceIngestReport> {
    if db.get_tree_by_name(&source.tree)?.is_none() {
        bail!(
            "target tree '{}' does not exist for source '{}'; create it first with `snow tree create {}`",
            source.tree,
            source.id,
            source.tree
        );
    }

    let (entries, ignored) = scan_source(source)?;
    let mut report = SourceIngestReport {
        source_id: source.id.clone(),
        tree: source.tree.clone(),
        scanned: entries.len(),
        skipped_ignored: ignored,
        ..SourceIngestReport::default()
    };

    let now = Utc::now();
    let mut state = BatchState::default();
    let mut stopped_early = false;

    for entry in &entries {
        if stop.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
            stopped_early = true;
            break;
        }

        if source.mode == SourceMode::Mirror {
            match entry.kind {
                EntityKind::File => {
                    if db.is_mirror_unchanged(
                        &source.id,
                        &entry.rel_path,
                        entry.size,
                        entry.mtime,
                    )? {
                        report.skipped_unchanged += 1;
                        continue;
                    }
                }
                EntityKind::Group | EntityKind::Symlink => {
                    if existing_entity_matches(
                        db,
                        &source.tree,
                        &entry.rel_path,
                        entry.kind,
                        &entry.meta,
                    )? {
                        report.skipped_unchanged_entries += 1;
                        continue;
                    }
                }
            }
        }

        if source.mode == SourceMode::Dropzone
            && matches!(entry.kind, EntityKind::File | EntityKind::Symlink)
            && !is_stable(entry.mtime, now, source.cooldown_secs)
        {
            report.skipped_cooldown += 1;
            continue;
        }

        let entry_bytes = if entry.kind == EntityKind::File {
            entry.size
        } else {
            0
        };

        if !state.items.is_empty()
            && (state.items.len() as u64 >= source.batch_max_files
                || state.bytes.saturating_add(entry_bytes) > source.batch_max_bytes)
        {
            flush_batch(
                source,
                db,
                store,
                &mut state,
                &mut report,
                before_unlink.as_deref_mut(),
            )
            .await?;
        }

        let mut item = IngestBatchItem {
            tree_name: source.tree.clone(),
            virtual_path: entry.rel_path.clone(),
            kind: entry.kind,
            blob_hash: None,
            blob_size: None,
            meta_json: entry.meta_json.clone(),
            source_id: None,
            rel_path: None,
            clue: None,
        };

        match entry.kind {
            EntityKind::File => {
                let Some((source_fd, current_fingerprint)) =
                    open_source_file_at(&source.path, &entry.rel_path)?
                else {
                    tracing::warn!(
                        path = %entry.abs_path.display(),
                        "source disappeared before read; skipping"
                    );
                    continue;
                };
                if current_fingerprint != entry.fingerprint {
                    tracing::warn!(
                        path = %entry.abs_path.display(),
                        "source fingerprint (dev, ino, size, mtime) changed since scan; refusing to read, leaving it for the next scan"
                    );
                    continue;
                }
                let pinned_path = pinned_fd_path(source_fd.as_raw_fd());
                let (hash, size) = compute_sha256_file(&pinned_path).await.with_context(|| {
                    format!(
                        "failed to hash source file {} for source {}",
                        entry.abs_path.display(),
                        source.id
                    )
                })?;
                let options = match source.mode {
                    SourceMode::Dropzone => LocalIngestOptions::dropzone_auto(),
                    SourceMode::Mirror => LocalIngestOptions::reflink_or_copy(),
                };
                store
                    .ingest_local_file(&hash, &pinned_path, options)
                    .await
                    .with_context(|| {
                        format!(
                            "failed to ingest blob for {} from source {}",
                            entry.abs_path.display(),
                            source.id
                        )
                    })?;
                drop(source_fd);
                item.blob_hash = Some(hash);
                item.blob_size = Some(size);
                if source.mode == SourceMode::Mirror {
                    item.source_id = Some(source.id.clone());
                    item.rel_path = Some(entry.rel_path.clone());
                }
                item.clue = Some(IngestClueInput {
                    source_host: source.source_host.clone(),
                    orig_path: entry.abs_path.to_string_lossy().into_owned(),
                    mtime: entry.mtime,
                });
            }
            EntityKind::Symlink | EntityKind::Group => {}
        }

        if source.mode == SourceMode::Dropzone
            && matches!(entry.kind, EntityKind::File | EntityKind::Symlink)
        {
            state.deletes.push(PendingDelete {
                path: entry.abs_path.clone(),
                fingerprint: entry.fingerprint,
            });
        }

        state.items.push(item);
        state.bytes = state.bytes.saturating_add(entry_bytes);

        if state.items.len() as u64 >= source.batch_max_files
            || state.bytes >= source.batch_max_bytes
        {
            flush_batch(
                source,
                db,
                store,
                &mut state,
                &mut report,
                before_unlink.as_deref_mut(),
            )
            .await?;
        }
    }

    if !state.items.is_empty() {
        flush_batch(source, db, store, &mut state, &mut report, before_unlink).await?;
    }

    if source.mode == SourceMode::Dropzone && !stopped_early {
        cleanup_empty_dirs(&source.path);
    }

    if source.mode == SourceMode::Mirror
        && !stopped_early
        && !stop.is_some_and(|flag| flag.load(Ordering::SeqCst))
    {
        // Mirror entries skipped as unchanged never reach `flush_batch`, so a
        // previous post-commit materialize failure would otherwise leave the
        // view stale forever. Re-project the tree at the end of every mirror
        // pass so the failed materialization is retried on the next ingest.
        materialize_tree(db, store, &source.tree, false).with_context(|| {
            format!(
                "incremental materialize failed for mirror tree '{}' for source {}",
                source.tree, source.id
            )
        })?;
    }

    Ok(report)
}

/// Ingest every configured source, optionally stopping after the current batch.
pub async fn ingest_all_with_stop(
    config: &AppConfig,
    db: &MetaDb,
    store: &LocalFsBlobStore,
    stop: Option<&AtomicBool>,
) -> Result<IngestReport> {
    let mut report = IngestReport::default();
    for source in &config.sources {
        if stop.is_some_and(|flag| flag.load(Ordering::SeqCst)) {
            break;
        }
        let source_report = ingest_source(source, db, store, stop).await?;
        report.sources.push(source_report);
    }
    Ok(report)
}

/// Ingest every configured source once.
pub async fn ingest_all(
    config: &AppConfig,
    db: &MetaDb,
    store: &LocalFsBlobStore,
) -> Result<IngestReport> {
    ingest_all_with_stop(config, db, store, None).await
}

fn cleanup_empty_dirs(root: &Path) {
    let root_fd = match safe_fs::open_dir_nofollow(root) {
        Ok(fd) => fd,
        Err(err) => {
            tracing::warn!(
                path = %root.display(),
                error = %err,
                "failed to open dropzone root for empty-directory cleanup"
            );
            return;
        }
    };
    if let Err(err) = cleanup_empty_dirs_at(root_fd.as_raw_fd(), Path::new(""), root) {
        tracing::warn!(
            path = %root.display(),
            error = %err,
            "failed to clean empty dropzone directories"
        );
    }
}

/// Recursively clean empty non-ignored directories relative to an already
/// opened directory fd. Symlinks and non-directories are never followed, and
/// removal uses `unlinkat(AT_REMOVEDIR)` against the verified parent fd.
fn cleanup_empty_dirs_at(dir_fd: RawFd, rel_dir: &Path, display_dir: &Path) -> Result<()> {
    let names = safe_fs::read_dir_names(dir_fd).with_context(|| {
        format!(
            "failed to enumerate dropzone directory {}",
            display_dir.display()
        )
    })?;
    for name in names {
        let child_rel = rel_dir.join(&name);
        if is_ignored_path(&child_rel) {
            continue;
        }
        let child_display = display_dir.join(&name);
        let stat = match safe_fs::fstatat_nofollow(dir_fd, &name) {
            Ok(stat) => stat,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to stat dropzone path {}", child_display.display())
                })
            }
        };
        if !safe_fs::mode_is_dir(&stat) {
            // Regular files and symlinks are never candidates for directory
            // cleanup (and symlinks are never followed).
            continue;
        }
        let child_fd = match safe_fs::openat_dir_nofollow(dir_fd, &name) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err)
                if err.raw_os_error() == Some(libc::ELOOP)
                    || err.raw_os_error() == Some(libc::ENOTDIR) =>
            {
                tracing::warn!(
                    path = %child_display.display(),
                    "skipping dropzone path replaced by a symlink or non-directory during empty-directory cleanup"
                );
                continue;
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to open dropzone directory {} for cleanup",
                        child_display.display()
                    )
                })
            }
        };
        let child_result = cleanup_empty_dirs_at(child_fd.as_raw_fd(), &child_rel, &child_display);
        drop(child_fd);
        child_result?;
        match safe_fs::unlinkat(dir_fd, &name, true) {
            Ok(()) => {}
            Err(err)
                if err.raw_os_error() == Some(libc::ENOTEMPTY)
                    || err.raw_os_error() == Some(libc::EEXIST) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err)
                if err.raw_os_error() == Some(libc::ENOTDIR)
                    || err.raw_os_error() == Some(libc::ELOOP) =>
            {
                tracing::warn!(
                    path = %child_display.display(),
                    "refusing to remove dropzone directory replaced by a symlink or non-directory"
                );
            }
            Err(err) => {
                tracing::warn!(
                    path = %child_display.display(),
                    error = %err,
                    "failed to remove empty dropzone directory"
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    #[test]
    fn open_source_file_at_tracks_fingerprints_without_following_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let path = root.join("source.bin");
        fs::write(&path, b"original").unwrap();
        let (file, fingerprint) = open_source_file_at(root, "source.bin").unwrap().unwrap();
        drop(file);
        let (_, unchanged) = open_source_file_at(root, "source.bin").unwrap().unwrap();
        assert_eq!(unchanged, fingerprint);

        // Content/size change on the same inode.
        fs::write(&path, b"changed-content").unwrap();
        let (_, changed) = open_source_file_at(root, "source.bin").unwrap().unwrap();
        assert_ne!(changed, fingerprint);

        // Replacement via rename changes the inode even with identical bytes.
        let replacement = root.join("replacement.bin");
        fs::write(&replacement, b"changed-content").unwrap();
        fs::rename(&replacement, &path).unwrap();
        let (_, new_fingerprint) = open_source_file_at(root, "source.bin").unwrap().unwrap();
        assert_ne!(new_fingerprint, fingerprint);
        let (_, new_unchanged) = open_source_file_at(root, "source.bin").unwrap().unwrap();
        assert_eq!(new_unchanged, new_fingerprint);

        // A symlink leaf is rejected fail-closed instead of following its target.
        let link = root.join("link");
        symlink("missing-target", &link).unwrap();
        let err = open_source_file_at(root, "link").unwrap_err();
        let message = format!("{err:#}");
        assert!(message.contains("symlink"), "unexpected error: {message}");

        // Symlink fingerprints still use lstat metadata (via fstatat_nofollow).
        let root_fd = safe_fs::open_dir_nofollow(root).unwrap();
        let link_stat =
            safe_fs::fstatat_nofollow(root_fd.as_raw_fd(), std::ffi::OsStr::new("link")).unwrap();
        assert!(safe_fs::mode_is_symlink(&link_stat));
        let link_fingerprint = SourceFingerprint::from_stat(&link_stat);
        assert_eq!(link_fingerprint.size, b"missing-target".len() as u64);

        // Missing sources report None.
        fs::remove_file(&path).unwrap();
        assert!(open_source_file_at(root, "source.bin").unwrap().is_none());
    }

    #[test]
    fn open_source_file_at_rejects_symlinked_parent_and_preserves_sentinels() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("drop");
        fs::create_dir_all(&root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(&outside).unwrap();
        fs::write(outside.join("secret.txt"), b"outside secret").unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside sentinel").unwrap();
        symlink(&outside, root.join("escape")).unwrap();

        let err = open_source_file_at(&root, "escape/secret.txt").unwrap_err();
        let message = format!("{err:#}");
        assert!(
            message.contains("symlink") || message.contains("non-directory"),
            "unexpected error: {message}"
        );
        assert_eq!(
            fs::read(outside.join("secret.txt")).unwrap(),
            b"outside secret"
        );
        assert_eq!(
            fs::read(outside.join("sentinel.txt")).unwrap(),
            b"outside sentinel"
        );
        assert!(fs::symlink_metadata(root.join("escape"))
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn cleanup_empty_ancestors_stops_at_source_root_and_non_empty_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("drop");
        let nested = root.join("a/b");
        fs::create_dir_all(&nested).unwrap();
        let file = nested.join("file.txt");
        fs::write(&file, b"x").unwrap();
        fs::remove_file(&file).unwrap();

        cleanup_empty_ancestors(&root, Some(&nested));
        assert!(root.is_dir(), "source root must never be removed");
        assert!(!root.join("a").exists(), "empty ancestors must be removed");

        let keep_dir = root.join("keep");
        fs::create_dir_all(&keep_dir).unwrap();
        let ignored = keep_dir.join(".DS_Store");
        fs::write(&ignored, b"ignored").unwrap();
        cleanup_empty_ancestors(&root, Some(&keep_dir));
        assert!(keep_dir.exists(), "non-empty directory must be preserved");
        assert!(ignored.exists());
    }

    #[test]
    fn cleanup_empty_ancestors_does_not_follow_symlinked_parent() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("drop");
        fs::create_dir_all(&root).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("victim")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside sentinel").unwrap();
        let symlinked_parent = root.join("escape");
        symlink(&outside, &symlinked_parent).unwrap();

        cleanup_empty_ancestors(&root, Some(&root.join("escape/victim")));

        assert!(
            outside.join("victim").is_dir(),
            "must not delete empty directories reached through a symlink"
        );
        assert_eq!(
            fs::read(outside.join("sentinel.txt")).unwrap(),
            b"outside sentinel"
        );
        assert!(fs::symlink_metadata(&symlinked_parent)
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(root.is_dir());
    }

    #[test]
    fn cleanup_empty_dirs_does_not_follow_symlinked_parents() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("drop");
        fs::create_dir_all(root.join("empty/nested")).unwrap();
        let outside = dir.path().join("outside");
        fs::create_dir_all(outside.join("keep-empty")).unwrap();
        fs::write(outside.join("sentinel.txt"), b"outside sentinel").unwrap();
        let symlinked_dir = root.join("linked");
        symlink(&outside, &symlinked_dir).unwrap();

        cleanup_empty_dirs(&root);

        assert!(!root.join("empty").exists());
        assert!(
            outside.join("keep-empty").is_dir(),
            "must not remove directories inside a symlinked target"
        );
        assert_eq!(
            fs::read(outside.join("sentinel.txt")).unwrap(),
            b"outside sentinel"
        );
        assert!(fs::symlink_metadata(&symlinked_dir)
            .unwrap()
            .file_type()
            .is_symlink());
        assert!(root.is_dir());
    }

    #[test]
    fn unlink_source_quarantines_leaf_so_recreated_entry_is_not_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("drop");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("race.txt");
        fs::write(&path, b"original-content").unwrap();
        let (file, expected) = open_source_file_at(&root, "race.txt").unwrap().unwrap();
        drop(file);

        let outcome = unlink_source_if_unchanged_with_hook(
            &root,
            &path,
            &expected,
            Some(&mut |original: &Path| {
                // Simulate a concurrent writer recreating the original leaf
                // name right after it was moved to quarantine.
                fs::write(original, b"new-content-must-survive").unwrap();
            }),
        )
        .unwrap();
        assert!(matches!(outcome, UnlinkOutcome::Removed));
        assert_eq!(
            fs::read(&path).unwrap(),
            b"new-content-must-survive",
            "concurrently recreated leaf must not be deleted"
        );
        let leftovers: Vec<_> = fs::read_dir(&root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name.to_string_lossy().starts_with(".snowstor-unlink-"))
            .collect();
        assert!(leftovers.is_empty(), "quarantine leftovers: {leftovers:?}");
    }

    #[test]
    fn unlink_source_restores_changed_entry_from_quarantine() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("drop");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("changed.txt");
        fs::write(&path, b"original").unwrap();
        let (file, expected) = open_source_file_at(&root, "changed.txt").unwrap().unwrap();
        drop(file);
        fs::write(&path, b"changed-content-longer").unwrap();

        let outcome = unlink_source_if_unchanged(&root, &path, &expected).unwrap();
        assert!(matches!(outcome, UnlinkOutcome::Changed));
        assert_eq!(fs::read(&path).unwrap(), b"changed-content-longer");
        let leftovers: Vec<_> = fs::read_dir(&root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name.to_string_lossy().starts_with(".snowstor-unlink-"))
            .collect();
        assert!(leftovers.is_empty(), "quarantine leftovers: {leftovers:?}");
    }
}
