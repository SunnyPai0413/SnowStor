//! Pure-filesystem Mark-and-Sweep garbage collection for local blobs.
//!
//! The active blob set is computed by the caller (the SQLite catalog in `MetaDb`);
//! this module never opens SQLite. It scans only well-formed sharded blob paths
//! under `blobs/` and regular staging files directly under `staging/`, leaving
//! any unexpected path untouched and reported as skipped.

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::Path;
use std::time::SystemTime;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use snowstor_core::{BlobHash, DEFAULT_ORPHAN_GRACE_SECS, DEFAULT_STAGING_GRACE_SECS};

use crate::error::StorageResult;
use crate::local::{LocalFsBlobStore, BLOBS_DIR, STAGING_DIR};

/// Options controlling one filesystem blob-GC run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcOptions {
    /// Grace period in seconds for orphan blobs under `blobs/`.
    pub file_grace_secs: u64,
    /// Grace period in seconds for stale files under `staging/`.
    pub staging_grace_secs: u64,
    /// Report candidates without deleting anything.
    pub dry_run: bool,
    /// Optional clock override for deterministic tests.
    pub now_override: Option<DateTime<Utc>>,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            file_grace_secs: DEFAULT_ORPHAN_GRACE_SECS,
            staging_grace_secs: DEFAULT_STAGING_GRACE_SECS,
            dry_run: false,
            now_override: None,
        }
    }
}

impl GcOptions {
    /// Create options with a grace period and non-dry-run mode.
    pub fn new(file_grace_secs: u64) -> Self {
        Self {
            file_grace_secs,
            ..Self::default()
        }
    }

    /// Builder: set the orphan-blob grace period in seconds.
    pub fn with_grace_secs(mut self, file_grace_secs: u64) -> Self {
        self.file_grace_secs = file_grace_secs;
        self
    }

    /// Builder: set the staging-file grace period in seconds.
    pub fn with_staging_grace_secs(mut self, staging_grace_secs: u64) -> Self {
        self.staging_grace_secs = staging_grace_secs;
        self
    }

    /// Builder: toggle dry-run mode.
    pub fn with_dry_run(mut self, dry_run: bool) -> Self {
        self.dry_run = dry_run;
        self
    }

    /// Builder: override the reference clock.
    pub fn with_now(mut self, now: DateTime<Utc>) -> Self {
        self.now_override = Some(now);
        self
    }
}

/// Deterministic result of a filesystem blob-GC run.
///
/// All path lists contain sorted paths relative to the data root, using `/`
/// separators (for example `blobs/ab/cd/sha256-...` or `staging/old.tmp`).
/// `protected` lists young orphan blobs and young staging files; `skipped`
/// lists active blobs and any malformed/unexpected entries left untouched.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReport {
    /// Whether this was a dry run.
    pub dry_run: bool,
    /// Effective orphan-blob grace period in seconds.
    pub file_grace_secs: u64,
    /// Effective staging-file grace period in seconds.
    pub staging_grace_secs: u64,
    /// Number of active blob hashes supplied by the caller.
    pub active_blobs: usize,
    /// Paths actually deleted by this run.
    pub deleted: Vec<String>,
    /// Paths that would be deleted in a dry run (empty when not a dry run).
    pub would_delete: Vec<String>,
    /// Orphan/staging paths protected by the grace period.
    pub protected: Vec<String>,
    /// Active blobs and unexpected entries that were left untouched.
    pub skipped: Vec<String>,
}

/// Run filesystem blob GC for `store` with a caller-supplied active blob set.
///
/// `active_blobs` may contain anything convertible to the canonical
/// `<algorithm>-<hex>` string (for example [`BlobHash`] values or `String`s
/// loaded from SQLite).
pub fn run_blob_gc<I, S>(
    store: &LocalFsBlobStore,
    active_blobs: I,
    options: GcOptions,
) -> StorageResult<GcReport>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    run_gc_roots(
        store.data_root(),
        store.blobs_root(),
        store.staging_root(),
        active_blobs,
        options,
    )
}

/// Run filesystem blob GC directly from a data root directory.
pub fn run_blob_gc_at<I, S>(
    data_root: impl AsRef<Path>,
    active_blobs: I,
    options: GcOptions,
) -> StorageResult<GcReport>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let data_root = data_root.as_ref();
    let blobs_root = data_root.join(BLOBS_DIR);
    let staging_root = data_root.join(STAGING_DIR);
    run_gc_roots(data_root, &blobs_root, &staging_root, active_blobs, options)
}

impl LocalFsBlobStore {
    /// Run filesystem blob GC against this store.
    pub fn run_gc<I, S>(&self, active_blobs: I, options: GcOptions) -> StorageResult<GcReport>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        run_blob_gc(self, active_blobs, options)
    }
}

fn run_gc_roots<I, S>(
    data_root: &Path,
    blobs_root: &Path,
    staging_root: &Path,
    active_blobs: I,
    options: GcOptions,
) -> StorageResult<GcReport>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut active = BTreeSet::new();
    for raw in active_blobs {
        let hash = BlobHash::parse(raw.as_ref())?;
        active.insert(hash);
    }

    let now = options.now_override.unwrap_or_else(Utc::now);
    let grace_secs = options.file_grace_secs;
    let staging_grace_secs = options.staging_grace_secs;
    let grace = chrono::Duration::seconds(grace_secs.min((i64::MAX / 1000) as u64) as i64);
    let staging_grace =
        chrono::Duration::seconds(staging_grace_secs.min((i64::MAX / 1000) as u64) as i64);

    let mut deleted = BTreeSet::new();
    let mut would_delete = BTreeSet::new();
    let mut protected = BTreeSet::new();
    let mut skipped = BTreeSet::new();

    scan_blobs(
        data_root,
        blobs_root,
        &active,
        now,
        grace,
        options.dry_run,
        &mut deleted,
        &mut would_delete,
        &mut protected,
        &mut skipped,
    )?;
    scan_staging(
        data_root,
        staging_root,
        now,
        staging_grace,
        options.dry_run,
        &mut deleted,
        &mut would_delete,
        &mut protected,
        &mut skipped,
    )?;

    Ok(GcReport {
        dry_run: options.dry_run,
        file_grace_secs: grace_secs,
        staging_grace_secs,
        active_blobs: active.len(),
        deleted: deleted.into_iter().collect(),
        would_delete: would_delete.into_iter().collect(),
        protected: protected.into_iter().collect(),
        skipped: skipped.into_iter().collect(),
    })
}

#[allow(clippy::too_many_arguments)]
fn scan_blobs(
    data_root: &Path,
    blobs_root: &Path,
    active: &BTreeSet<BlobHash>,
    now: DateTime<Utc>,
    grace: chrono::Duration,
    dry_run: bool,
    deleted: &mut BTreeSet<String>,
    would_delete: &mut BTreeSet<String>,
    protected: &mut BTreeSet<String>,
    skipped: &mut BTreeSet<String>,
) -> StorageResult<()> {
    let shard1_entries = match read_dir_sorted(blobs_root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };

    for shard1 in shard1_entries {
        let shard1_path = shard1.path();
        let shard1_name = shard1.file_name();
        let Some(shard1_str) = shard1_name.to_str() else {
            skipped.insert(relative_label(data_root, &shard1_path));
            continue;
        };
        if !shard1.file_type()?.is_dir() || !is_shard_segment(shard1_str) {
            skipped.insert(relative_label(data_root, &shard1_path));
            continue;
        }

        for shard2 in read_dir_sorted(&shard1_path)? {
            let shard2_path = shard2.path();
            let shard2_name = shard2.file_name();
            let Some(shard2_str) = shard2_name.to_str() else {
                skipped.insert(relative_label(data_root, &shard2_path));
                continue;
            };
            if !shard2.file_type()?.is_dir() || !is_shard_segment(shard2_str) {
                skipped.insert(relative_label(data_root, &shard2_path));
                continue;
            }

            for entry in read_dir_sorted(&shard2_path)? {
                let path = entry.path();
                let rel = relative_label(data_root, &path);
                if !entry.file_type()?.is_file() {
                    skipped.insert(rel);
                    continue;
                }
                let file_name = entry.file_name();
                let Some(file_name_str) = file_name.to_str() else {
                    skipped.insert(rel);
                    continue;
                };
                let Ok(hash) = BlobHash::parse(file_name_str) else {
                    skipped.insert(rel);
                    continue;
                };
                let hex = hash.hex();
                if &hex[0..2] != shard1_str || &hex[2..4] != shard2_str {
                    skipped.insert(rel);
                    continue;
                }
                if active.contains(&hash) {
                    skipped.insert(rel);
                    continue;
                }

                let mtime = entry.metadata().ok().and_then(|meta| meta.modified().ok());
                if within_grace(mtime, now, grace) {
                    protected.insert(rel);
                    continue;
                }

                if dry_run {
                    would_delete.insert(rel);
                } else {
                    match std::fs::remove_file(&path) {
                        Ok(()) => {
                            deleted.insert(rel);
                        }
                        Err(err) if err.kind() == ErrorKind::NotFound => {}
                        Err(err) => return Err(err.into()),
                    }
                }
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn scan_staging(
    data_root: &Path,
    staging_root: &Path,
    now: DateTime<Utc>,
    grace: chrono::Duration,
    dry_run: bool,
    deleted: &mut BTreeSet<String>,
    would_delete: &mut BTreeSet<String>,
    protected: &mut BTreeSet<String>,
    skipped: &mut BTreeSet<String>,
) -> StorageResult<()> {
    let entries = match read_dir_sorted(staging_root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };

    for entry in entries {
        let path = entry.path();
        let rel = relative_label(data_root, &path);
        if !entry.file_type()?.is_file() {
            skipped.insert(rel);
            continue;
        }
        let mtime = entry.metadata().ok().and_then(|meta| meta.modified().ok());
        if within_grace(mtime, now, grace) {
            protected.insert(rel);
            continue;
        }
        if dry_run {
            would_delete.insert(rel);
        } else {
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    deleted.insert(rel);
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
    }

    Ok(())
}

fn read_dir_sorted(dir: &Path) -> std::io::Result<Vec<std::fs::DirEntry>> {
    let mut entries: Vec<std::fs::DirEntry> = std::fs::read_dir(dir)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    Ok(entries)
}

fn is_shard_segment(segment: &str) -> bool {
    segment.len() == 2
        && segment
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn within_grace(modified: Option<SystemTime>, now: DateTime<Utc>, grace: chrono::Duration) -> bool {
    let Some(modified) = modified else {
        return true;
    };
    let modified: DateTime<Utc> = modified.into();
    let age = now.signed_duration_since(modified);
    age < grace
}

fn relative_label(data_root: &Path, path: &Path) -> String {
    let relative = path.strip_prefix(data_root).unwrap_or(path);
    let parts: Vec<String> = relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect();
    if parts.is_empty() {
        relative.to_string_lossy().into_owned()
    } else {
        parts.join("/")
    }
}
