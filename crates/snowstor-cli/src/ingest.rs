//! Local directory ingester for Syncthing dropzone and mirror sources.
//!
//! The ingester walks each configured source directory without following
//! symlinks, applies the hard-coded Syncthing/OS ignore rules, computes
//! SHA-256 digests in a streaming fashion, stages blobs through
//! [`LocalFsBlobStore`], flushes each batch with one `syncfs` and one SQLite
//! transaction, and only deletes dropzone source files after the SQLite batch
//! commit succeeds.

use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use sha2::{Digest, Sha256};
use snowstor_core::{
    is_ignored_path, AppConfig, BlobHash, EntityKind, EntityMeta, HashAlgorithm, SourceConfig,
    SourceMode,
};
use snowstor_sidecar::{IngestBatchItem, IngestClueInput, SidecarDb};
use snowstor_storage::{LocalFsBlobStore, LocalIngestOptions};
use tokio::io::AsyncReadExt;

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
        self.sources.iter().map(SourceIngestReport::total_ingested).sum()
    }

    /// Sum of committed file entries across all sources.
    pub fn total_files_ingested(&self) -> usize {
        self.sources.iter().map(|source| source.files_ingested).sum()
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
}

/// Convert a [`SystemTime`] to canonical UTC RFC 3339 nanosecond text.
pub fn system_time_to_rfc3339(time: SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339_opts(SecondsFormat::Nanos, true)
}

/// Convert a [`SystemTime`] to a UTC [`DateTime`].
pub fn system_time_to_utc(time: SystemTime) -> DateTime<Utc> {
    DateTime::<Utc>::from(time)
}

/// Build validated entity metadata from POSIX filesystem metadata.
pub fn entity_meta_from_metadata(meta: &fs::Metadata, symlink_target: Option<String>) -> EntityMeta {
    let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    EntityMeta {
        mtime: system_time_to_rfc3339(modified),
        mode: meta.permissions().mode() & 0o7777,
        uid: Some(meta.uid()),
        gid: Some(meta.gid()),
        symlink_target,
    }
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
    let root_meta = fs::symlink_metadata(&source.path).with_context(|| {
        format!(
            "failed to stat source path {} for source {}",
            source.path.display(),
            source.id
        )
    })?;
    if !root_meta.file_type().is_dir() {
        bail!(
            "source path {} for source {} is not a directory",
            source.path.display(),
            source.id
        );
    }

    let mut entries = Vec::new();
    let mut ignored = 0usize;
    walk_source(&source.path, &source.path, &mut entries, &mut ignored)?;
    Ok((entries, ignored))
}

fn walk_source(
    root: &Path,
    dir: &Path,
    entries: &mut Vec<ScannedEntry>,
    ignored: &mut usize,
) -> Result<()> {
    let mut children: Vec<fs::DirEntry> = fs::read_dir(dir)
        .with_context(|| format!("failed to read directory {}", dir.display()))?
        .collect::<std::io::Result<Vec<_>>>()
        .with_context(|| format!("failed to enumerate directory {}", dir.display()))?;
    children.sort_by_key(|entry| entry.file_name());

    for child in children {
        let abs_path = child.path();
        let rel_buf = abs_path
            .strip_prefix(root)
            .map_err(|_| anyhow!("failed to compute relative path for {}", abs_path.display()))?;
        if is_ignored_path(rel_buf) {
            *ignored += 1;
            continue;
        }
        let rel_path = rel_buf
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 relative path: {}", rel_buf.display()))?
            .replace(std::path::MAIN_SEPARATOR, "/");
        let metadata = fs::symlink_metadata(&abs_path)
            .with_context(|| format!("failed to stat {}", abs_path.display()))?;
        let file_type = metadata.file_type();
        let modified = system_time_to_utc(metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH));

        if file_type.is_dir() {
            let meta = entity_meta_from_metadata(&metadata, None);
            meta.validate(EntityKind::Group)?;
            let meta_json = meta.to_json()?;
            entries.push(ScannedEntry {
                rel_path: rel_path.clone(),
                abs_path: abs_path.clone(),
                kind: EntityKind::Group,
                meta,
                meta_json,
                size: 0,
                mtime: modified,
            });
            walk_source(root, &abs_path, entries, ignored)?;
        } else if file_type.is_file() {
            let meta = entity_meta_from_metadata(&metadata, None);
            meta.validate(EntityKind::File)?;
            let meta_json = meta.to_json()?;
            entries.push(ScannedEntry {
                rel_path,
                abs_path,
                kind: EntityKind::File,
                meta,
                meta_json,
                size: metadata.len(),
                mtime: modified,
            });
        } else if file_type.is_symlink() {
            let target_os = fs::read_link(&abs_path)
                .with_context(|| format!("failed to read symlink {}", abs_path.display()))?;
            let target = target_os.into_os_string().into_string().map_err(|_| {
                anyhow!(
                    "non-UTF-8 symlink target for {} is not supported",
                    abs_path.display()
                )
            })?;
            let meta = entity_meta_from_metadata(&metadata, Some(target));
            meta.validate(EntityKind::Symlink)?;
            let meta_json = meta.to_json()?;
            entries.push(ScannedEntry {
                rel_path,
                abs_path,
                kind: EntityKind::Symlink,
                meta,
                meta_json,
                size: 0,
                mtime: modified,
            });
        }
        // Sockets, FIFOs, and device nodes are intentionally ignored.
    }
    Ok(())
}

fn is_stable(mtime: DateTime<Utc>, now: DateTime<Utc>, cooldown_secs: u64) -> bool {
    if cooldown_secs == 0 {
        return true;
    }
    let cooldown = ChronoDuration::seconds(cooldown_secs.min(i64::MAX as u64) as i64);
    now.signed_duration_since(mtime) >= cooldown
}

fn existing_entity_matches(
    db: &SidecarDb,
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

async fn flush_batch(
    source: &SourceConfig,
    db: &SidecarDb,
    store: &LocalFsBlobStore,
    batch: &mut Vec<IngestBatchItem>,
    deletes: &mut Vec<PathBuf>,
    batch_bytes: &mut u64,
    report: &mut SourceIngestReport,
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    store
        .sync_filesystem()
        .with_context(|| format!("syncfs failed for source {}", source.id))?;
    report.syncfs_calls += 1;

    let items = std::mem::take(batch);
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

    if source.mode == SourceMode::Dropzone {
        for path in deletes.drain(..) {
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => {
                    tracing::warn!(
                        path = %path.display(),
                        error = %err,
                        "failed to delete committed dropzone source file"
                    );
                }
            }
        }
    } else {
        deletes.clear();
    }
    *batch_bytes = 0;
    Ok(())
}

/// Ingest a single configured source.
pub async fn ingest_source(
    source: &SourceConfig,
    db: &SidecarDb,
    store: &LocalFsBlobStore,
    stop: Option<&AtomicBool>,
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
    let mut batch: Vec<IngestBatchItem> = Vec::new();
    let mut batch_deletes: Vec<PathBuf> = Vec::new();
    let mut batch_bytes = 0u64;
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

        if !batch.is_empty()
            && (batch.len() as u64 >= source.batch_max_files
                || batch_bytes.saturating_add(entry_bytes) > source.batch_max_bytes)
        {
            flush_batch(
                source,
                db,
                store,
                &mut batch,
                &mut batch_deletes,
                &mut batch_bytes,
                &mut report,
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
                let (hash, size) = compute_sha256_file(&entry.abs_path).await?;
                let options = match source.mode {
                    SourceMode::Dropzone => LocalIngestOptions::dropzone_auto(),
                    SourceMode::Mirror => LocalIngestOptions::reflink_or_copy(),
                };
                store
                    .ingest_local_file(&hash, &entry.abs_path, options)
                    .await
                    .with_context(|| {
                        format!(
                            "failed to ingest blob for {} from source {}",
                            entry.abs_path.display(),
                            source.id
                        )
                    })?;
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
            batch_deletes.push(entry.abs_path.clone());
        }

        batch.push(item);
        batch_bytes = batch_bytes.saturating_add(entry_bytes);

        if batch.len() as u64 >= source.batch_max_files
            || batch_bytes >= source.batch_max_bytes
        {
            flush_batch(
                source,
                db,
                store,
                &mut batch,
                &mut batch_deletes,
                &mut batch_bytes,
                &mut report,
            )
            .await?;
        }
    }

    if !batch.is_empty() {
        flush_batch(
            source,
            db,
            store,
            &mut batch,
            &mut batch_deletes,
            &mut batch_bytes,
            &mut report,
        )
        .await?;
    }

    if source.mode == SourceMode::Dropzone && !stopped_early {
        cleanup_empty_dirs(&source.path);
    }

    Ok(report)
}

/// Ingest every configured source, optionally stopping after the current batch.
pub async fn ingest_all_with_stop(
    config: &AppConfig,
    db: &SidecarDb,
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
    db: &SidecarDb,
    store: &LocalFsBlobStore,
) -> Result<IngestReport> {
    ingest_all_with_stop(config, db, store, None).await
}

fn cleanup_empty_dirs(root: &Path) {
    let mut dirs = Vec::new();
    collect_non_ignored_dirs(root, root, &mut dirs);
    dirs.sort_by_key(|path| std::cmp::Reverse(path.components().count()));
    for dir in dirs {
        match fs::remove_dir(&dir) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::DirectoryNotEmpty => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => {
                tracing::warn!(
                    path = %dir.display(),
                    error = %err,
                    "failed to remove empty dropzone directory"
                );
            }
        }
    }
}

fn collect_non_ignored_dirs(root: &Path, dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(rel) = path.strip_prefix(root) else {
            continue;
        };
        if is_ignored_path(rel) {
            continue;
        }
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_dir() {
            collect_non_ignored_dirs(root, &path, out);
            out.push(path);
        }
    }
}
