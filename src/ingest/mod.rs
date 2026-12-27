//! Local directory ingester for dropzone and mirror sources.
use std::ffi::OsString;
use std::io::ErrorKind as EK;
use std::os::fd::{AsRawFd, RawFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;

use crate::config::{AppConfig, SourceConfig, SourceMode};
use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore, LocalIngestOptions, SourceFingerprint};
use crate::ignore::is_ignored_path;
use crate::materialize::materialize_tree;
use crate::model::{EntityKind, EntityMeta, IngestBatchItem, IngestClueInput};

mod scan;
pub(crate) use scan::hash_file;
pub use scan::{entity_meta_from_metadata, system_time_to_rfc3339, system_time_to_utc};
use scan::{is_stable, open_source_file_at, pinned_fd_path, rel_components, scan_source};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceIngestReport {
    pub source_id: String,
    pub tree: String,
    pub scanned: usize,
    pub skipped_ignored: usize,
    pub skipped_cooldown: usize,
    pub skipped_unchanged: usize,
    pub skipped_unchanged_entries: usize,
    pub files_ingested: usize,
    pub symlinks_ingested: usize,
    pub directories_ingested: usize,
    pub batches: usize,
    pub syncfs_calls: usize,
    pub transactions: usize,
}
impl SourceIngestReport {
    pub fn total_ingested(&self) -> usize {
        self.files_ingested + self.symlinks_ingested + self.directories_ingested
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestReport {
    pub sources: Vec<SourceIngestReport>,
}
impl IngestReport {
    pub fn total_ingested(&self) -> usize {
        self.sources
            .iter()
            .map(SourceIngestReport::total_ingested)
            .sum()
    }
    pub fn total_files_ingested(&self) -> usize {
        self.sources.iter().map(|s| s.files_ingested).sum()
    }
}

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
    let Some(id) = entry.entity_id else {
        return Ok(false);
    };
    let Some(entity) = db.get_entity(&id)? else {
        return Ok(false);
    };
    Ok(entity.kind == kind && entity.meta == *meta)
}

fn unlink_source_if_unchanged(
    root: &Path,
    path: &Path,
    expected: &SourceFingerprint,
) -> Result<UnlinkOutcome> {
    let rel = path.strip_prefix(root).map_err(|_| {
        anyhow!(
            "refusing to unlink source path {} outside source root",
            path.display()
        )
    })?;
    let mut comps = rel_components(rel)?;
    let leaf = comps.pop().ok_or_else(|| {
        anyhow!(
            "refusing to unlink source path without a file name: {}",
            path.display()
        )
    })?;
    let root_fd = sfs::open_dir_nofollow(root)?;
    let mut cur = root_fd;
    for name in &comps {
        cur = match sfs::openat_dir_nofollow(cur.as_raw_fd(), name) {
            Ok(fd) => fd,
            Err(e) if e.kind() == EK::NotFound => return Ok(UnlinkOutcome::Missing),
            Err(e) if sfs::is_no_follow_error(&e) => bail!(
                "refusing to unlink source path {}: parent {:?} is a symlink or non-directory",
                path.display(),
                name.to_string_lossy()
            ),
            Err(e) => return Err(e.into()),
        };
    }
    let mut quarantine: Option<OsString> = None;
    for _ in 0..16 {
        let candidate = sfs::unique_temp_name("unlink");
        match sfs::renameat2_noreplace(cur.as_raw_fd(), &leaf, cur.as_raw_fd(), &candidate) {
            Ok(()) => {
                quarantine = Some(candidate);
                break;
            }
            Err(e) if e.kind() == EK::NotFound => return Ok(UnlinkOutcome::Missing),
            Err(e) if e.kind() == EK::AlreadyExists => continue,
            Err(e) => return Err(e.into()),
        }
    }
    let Some(quarantine) = quarantine else {
        bail!(
            "failed to allocate a quarantine name for source {}",
            path.display()
        )
    };
    let st = match sfs::fstatat_nofollow(cur.as_raw_fd(), &quarantine) {
        Ok(s) => s,
        Err(e) if e.kind() == EK::NotFound => return Ok(UnlinkOutcome::Missing),
        Err(e) => {
            let _ = sfs::renameat2_noreplace(cur.as_raw_fd(), &quarantine, cur.as_raw_fd(), &leaf);
            return Err(e.into());
        }
    };
    if SourceFingerprint::from_stat(&st) != *expected {
        return match sfs::renameat2_noreplace(cur.as_raw_fd(), &quarantine, cur.as_raw_fd(), &leaf)
        {
            Ok(()) => Ok(UnlinkOutcome::Changed),
            Err(e) if e.kind() == EK::AlreadyExists => {
                tracing::warn!(path = %path.display(), "source changed and name recreated; leaving quarantined");
                Ok(UnlinkOutcome::Changed)
            }
            Err(e) if e.kind() == EK::NotFound => Ok(UnlinkOutcome::Changed),
            Err(e) => Err(e.into()),
        };
    }
    match sfs::unlinkat(cur.as_raw_fd(), &quarantine, false) {
        Ok(()) => Ok(UnlinkOutcome::Removed),
        Err(e) if e.kind() == EK::NotFound => Ok(UnlinkOutcome::Missing),
        Err(e) if e.raw_os_error() == Some(libc::EISDIR) => {
            bail!(
                "refusing to unlink source path {}: path became a directory",
                path.display()
            )
        }
        Err(e) => Err(e.into()),
    }
}

async fn flush_batch<F: FnMut(&Path)>(
    source: &SourceConfig,
    db: &MetaDb,
    store: &BlobStore,
    state: &mut BatchState,
    report: &mut SourceIngestReport,
    mut before_unlink: Option<&mut F>,
) -> Result<()> {
    if state.items.is_empty() {
        return Ok(());
    }
    store.sync_filesystem()?;
    report.syncfs_calls += 1;
    let items = std::mem::take(&mut state.items);
    db.ingest_batch(&items)?;
    report.transactions += 1;
    report.batches += 1;
    for item in &items {
        match item.kind {
            EntityKind::File => report.files_ingested += 1,
            EntityKind::Symlink => report.symlinks_ingested += 1,
            EntityKind::Group => report.directories_ingested += 1,
        }
    }
    materialize_tree(db, store, &source.tree, false)
        .context("incremental materialize failed after batch commit")?;
    if source.mode == SourceMode::Dropzone {
        for delete in state.deletes.drain(..) {
            if let Some(cb) = before_unlink.as_deref_mut() {
                cb(&delete.path);
            }
            match unlink_source_if_unchanged(&source.path, &delete.path, &delete.fingerprint) {
                Ok(UnlinkOutcome::Removed) => {}
                Ok(UnlinkOutcome::Changed) => {
                    tracing::warn!(path = %delete.path.display(), "source changed; refusing to delete")
                }
                Ok(UnlinkOutcome::Missing) => {
                    tracing::warn!(path = %delete.path.display(), "source disappeared before unlink")
                }
                Err(e) => {
                    tracing::warn!(path = %delete.path.display(), error = %e, "refusing to delete source")
                }
            }
        }
    } else {
        state.deletes.clear();
    }
    state.bytes = 0;
    Ok(())
}

pub async fn ingest_source(
    source: &SourceConfig,
    db: &MetaDb,
    store: &BlobStore,
    stop: Option<&AtomicBool>,
) -> Result<SourceIngestReport> {
    ingest_source_impl::<fn(&Path)>(source, db, store, stop, None).await
}

#[doc(hidden)]
pub async fn ingest_source_with_before_unlink_hook<F>(
    source: &SourceConfig,
    db: &MetaDb,
    store: &BlobStore,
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
    store: &BlobStore,
    stop: Option<&AtomicBool>,
    mut before_unlink: Option<&mut F>,
) -> Result<SourceIngestReport> {
    if db.get_tree_by_name(&source.tree)?.is_none() {
        bail!(
            "target tree '{}' does not exist for source '{}'",
            source.tree,
            source.id
        );
    }
    let (entries, ignored) = scan_source(source)?;
    let mut report = SourceIngestReport {
        source_id: source.id.clone(),
        tree: source.tree.clone(),
        scanned: entries.len(),
        skipped_ignored: ignored,
        ..Default::default()
    };
    let now = Utc::now();
    let mut state = BatchState::default();
    let mut stopped_early = false;
    for entry in &entries {
        if stop.is_some_and(|f| f.load(Ordering::SeqCst)) {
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
        if entry.kind == EntityKind::File {
            let Some((fd, fingerprint)) = open_source_file_at(&source.path, &entry.rel_path)?
            else {
                tracing::warn!(path = %entry.abs_path.display(), "source disappeared before read");
                continue;
            };
            if fingerprint != entry.fingerprint {
                tracing::warn!(path = %entry.abs_path.display(), "source fingerprint changed before read");
                continue;
            }
            let pinned = pinned_fd_path(fd.as_raw_fd());
            let (hash, size) = hash_file(&pinned)?;
            store.ingest_local_file(&hash, &pinned, LocalIngestOptions::default())?;
            drop(fd);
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
        && !stop.is_some_and(|f| f.load(Ordering::SeqCst))
    {
        materialize_tree(db, store, &source.tree, false)
            .context("incremental materialize failed for mirror tree")?;
    }
    Ok(report)
}

pub async fn ingest_all_with_stop(
    config: &AppConfig,
    db: &MetaDb,
    store: &BlobStore,
    stop: Option<&AtomicBool>,
) -> Result<IngestReport> {
    let mut report = IngestReport::default();
    for source in &config.sources {
        if stop.is_some_and(|f| f.load(Ordering::SeqCst)) {
            break;
        }
        report
            .sources
            .push(ingest_source(source, db, store, stop).await?);
    }
    Ok(report)
}
pub async fn ingest_all(
    config: &AppConfig,
    db: &MetaDb,
    store: &BlobStore,
) -> Result<IngestReport> {
    ingest_all_with_stop(config, db, store, None).await
}

fn cleanup_empty_dirs(root: &Path) {
    let root_fd = match sfs::open_dir_nofollow(root) {
        Ok(fd) => fd,
        Err(e) => {
            tracing::warn!(path = %root.display(), error = %e, "failed to open dropzone root");
            return;
        }
    };
    if let Err(e) = cleanup_empty_dirs_at(root_fd.as_raw_fd(), Path::new(""), root) {
        tracing::warn!(path = %root.display(), error = %e, "failed to clean dropzone directories");
    }
}

fn cleanup_empty_dirs_at(dir_fd: RawFd, rel_dir: &Path, display: &Path) -> Result<()> {
    for name in sfs::read_dir_names(dir_fd)? {
        let child_rel = rel_dir.join(&name);
        if is_ignored_path(&child_rel) {
            continue;
        }
        let child_display = display.join(&name);
        let st = match sfs::fstatat_nofollow(dir_fd, &name) {
            Ok(s) => s,
            Err(e) if e.kind() == EK::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if !sfs::mode_is_dir(&st) {
            continue;
        }
        let child_fd = match sfs::openat_dir_nofollow(dir_fd, &name) {
            Ok(fd) => fd,
            Err(e) if e.kind() == EK::NotFound => continue,
            Err(e) if sfs::is_no_follow_error(&e) => {
                tracing::warn!(path = %child_display.display(), "skipping replaced dropzone path");
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        let res = cleanup_empty_dirs_at(child_fd.as_raw_fd(), &child_rel, &child_display);
        drop(child_fd);
        res?;
        match sfs::unlinkat(dir_fd, &name, true) {
            Ok(()) => {}
            Err(e) if matches!(e.raw_os_error(), Some(libc::ENOTEMPTY) | Some(libc::EEXIST)) => {}
            Err(e) if e.kind() == EK::NotFound => {}
            Err(e) if sfs::is_no_follow_error(&e) => {
                tracing::warn!(path = %child_display.display(), "refusing to remove replaced directory");
            }
            Err(e) => {
                tracing::warn!(path = %child_display.display(), error = %e, "failed to remove directory")
            }
        }
    }
    Ok(())
}
