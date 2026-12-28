//! Unified plan/apply GC for blobs, staging files, and orphan entities.
use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};

use anyhow::Result;
use chrono::{DateTime, Duration, Utc};

use crate::config::{DEFAULT_ORPHAN_GRACE_SECS, DEFAULT_STAGING_GRACE_SECS};
use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore};
use crate::materialize::{materialize_all, MaterializeReport};
use crate::model::BlobHash;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcOptions {
    pub enabled: bool,
    pub prune_orphans: bool,
    pub orphan_grace: Duration,
    pub staging_grace: Duration,
    pub dry_run: bool,
}
impl Default for GcOptions {
    fn default() -> Self {
        let secs = |n: u64| Duration::seconds(n as i64);
        Self {
            enabled: true,
            prune_orphans: false,
            dry_run: false,
            orphan_grace: secs(DEFAULT_ORPHAN_GRACE_SECS),
            staging_grace: secs(DEFAULT_STAGING_GRACE_SECS),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcPlan {
    pub enabled: bool,
    pub orphan_total: usize,
    pub eligible_orphan_entities: Vec<String>,
    pub orphan_blobs: Vec<BlobHash>,
    pub orphan_blob_bytes: u64,
    pub stale_staging: Vec<(OsString, u64)>,
    pub materialize_report: MaterializeReport,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcReport {
    pub skipped: bool,
    pub dry_run: bool,
    pub orphan_entities_total: usize,
    pub orphan_entities_eligible: usize,
    pub orphan_entities_pruned: usize,
    pub blobs_scanned: usize,
    pub orphan_blobs_found: usize,
    pub blobs_deleted: usize,
    pub bytes_reclaimed: u64,
    pub staging_deleted: usize,
    pub db_blobs_removed: usize,
}

/// Project all views, plan without writing, then apply unless `dry_run`.
pub fn run_gc_with_db(db: &MetaDb, store: &BlobStore, opts: &GcOptions) -> Result<GcReport> {
    let (plan, planned) = plan_gc(db, store, opts)?;
    if opts.dry_run {
        return Ok(planned);
    }
    let mut report = apply_gc(db, store, &plan)?;
    report.blobs_scanned = planned.blobs_scanned;
    Ok(report)
}

pub fn plan_gc(db: &MetaDb, store: &BlobStore, opts: &GcOptions) -> Result<(GcPlan, GcReport)> {
    if !opts.enabled {
        return Ok((
            GcPlan {
                enabled: false,
                ..GcPlan::default()
            },
            skipped(opts.dry_run),
        ));
    }
    // Projection runs first and aborts GC on any error.
    let materialize_report = materialize_all(db, store, opts.dry_run)?;
    let now = Utc::now();
    let (orphan_total, eligible, active) = if opts.prune_orphans {
        let (total, eligible) = db.list_eligible_orphan_entities(opts.orphan_grace, now)?;
        let active = db.active_blob_hashes_excluding_entities(&eligible)?;
        (total, eligible, active)
    } else {
        (0, Vec::new(), db.active_blob_hashes()?)
    };
    let base = GcPlan {
        enabled: true,
        orphan_total,
        eligible_orphan_entities: eligible,
        materialize_report,
        ..GcPlan::default()
    };
    scan_into(store, &active, opts, now, base)
}

pub fn apply_gc(db: &MetaDb, store: &BlobStore, plan: &GcPlan) -> Result<GcReport> {
    apply_plan(Some(db), store, plan)
}

/// Blob-layer GC without SQLite coordination (kept for pure BlobStore callers).
pub fn run_blob_gc(
    store: &BlobStore,
    active_hashes: &HashSet<BlobHash>,
    orphan_grace: Duration,
    staging_grace: Duration,
    dry_run: bool,
) -> Result<GcReport> {
    let opts = GcOptions {
        enabled: true,
        prune_orphans: false,
        orphan_grace,
        staging_grace,
        dry_run,
    };
    let base = GcPlan {
        enabled: true,
        ..GcPlan::default()
    };
    let (plan, report) = scan_into(store, active_hashes, &opts, Utc::now(), base)?;
    if dry_run {
        return Ok(report);
    }
    let mut applied = apply_plan(None, store, &plan)?;
    applied.blobs_scanned = report.blobs_scanned;
    Ok(applied)
}

fn skipped(dry_run: bool) -> GcReport {
    GcReport {
        skipped: true,
        dry_run,
        ..GcReport::default()
    }
}

fn scan_into(
    store: &BlobStore,
    active: &HashSet<BlobHash>,
    opts: &GcOptions,
    now: DateTime<Utc>,
    mut plan: GcPlan,
) -> Result<(GcPlan, GcReport)> {
    let (orphans, bytes, scanned) = scan_blobs(store, active, now, opts.orphan_grace)?;
    plan.orphan_blobs = orphans;
    plan.orphan_blob_bytes = bytes;
    plan.stale_staging = scan_staging(store, now, opts.staging_grace)?;
    let mut report = report_from_plan(&plan, opts.dry_run);
    report.blobs_scanned = scanned;
    Ok((plan, report))
}

fn report_from_plan(plan: &GcPlan, dry_run: bool) -> GcReport {
    let staging_bytes: u64 = plan.stale_staging.iter().map(|(_, s)| *s).sum();
    let found = plan.orphan_blobs.len();
    GcReport {
        dry_run,
        orphan_entities_total: plan.orphan_total,
        orphan_entities_eligible: plan.eligible_orphan_entities.len(),
        blobs_scanned: found,
        orphan_blobs_found: found,
        bytes_reclaimed: plan.orphan_blob_bytes + staging_bytes,
        ..GcReport::default()
    }
}

fn apply_plan(db: Option<&MetaDb>, store: &BlobStore, plan: &GcPlan) -> Result<GcReport> {
    if !plan.enabled {
        return Ok(skipped(false));
    }
    let pruned = match db.filter(|_| !plan.eligible_orphan_entities.is_empty()) {
        Some(db) => db.delete_entities_by_ids(&plan.eligible_orphan_entities)?,
        None => 0,
    };
    let (confirmed, blob_bytes) = delete_blob_files(store, &plan.orphan_blobs, db)?;
    let db_blobs_removed = match db.filter(|_| !confirmed.is_empty()) {
        Some(db) => db.delete_unreferenced_blobs(&confirmed)?,
        None => 0,
    };
    let (staging_deleted, staging_bytes) = delete_stale_staging(store, &plan.stale_staging)?;
    Ok(GcReport {
        orphan_entities_pruned: pruned,
        blobs_deleted: confirmed.len(),
        bytes_reclaimed: blob_bytes + staging_bytes,
        staging_deleted,
        db_blobs_removed,
        ..report_from_plan(plan, false)
    })
}

/// Delete orphan blob files via fixed dirfds. On any non-`NotFound` I/O error,
/// reconcile already-confirmed deletions with SQLite before returning the error.
fn delete_blob_files(
    store: &BlobStore,
    hashes: &[BlobHash],
    db: Option<&MetaDb>,
) -> Result<(Vec<BlobHash>, u64)> {
    let (mut confirmed, mut reclaimed) = (Vec::new(), 0u64);
    for hash in hashes {
        match delete_one_blob(store.blobs_fd(), hash) {
            Ok(Some(size)) => {
                confirmed.push(hash.clone());
                reclaimed += size;
            }
            Ok(None) => {}
            Err(err) => return Err(abort_delete(db, &confirmed, hash, err)),
        }
    }
    Ok((confirmed, reclaimed))
}

fn delete_one_blob(blobs_fd: RawFd, hash: &BlobHash) -> Result<Option<u64>> {
    let (p1, p2, name) = hash.shard_parts();
    let opened = sfs::openat_dir_nofollow(blobs_fd, OsStr::new(p1)).and_then(|d1| {
        let d2 = sfs::openat_dir_nofollow(d1.as_raw_fd(), OsStr::new(p2))?;
        Ok((d1, d2))
    });
    let (shard1, shard2) = match opened {
        Ok(pair) => pair,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Some(0)),
        Err(e) => return Err(e.into()),
    };
    let leaf = OsStr::new(name);
    let Some(st) = stat_opt(shard2.as_raw_fd(), leaf)? else {
        return Ok(Some(0));
    };
    if !sfs::mode_is_file(&st) {
        crate::warn_log(&format!("gc: skipping non-regular blob {hash}"));
        return Ok(None);
    }
    match sfs::unlinkat(shard2.as_raw_fd(), leaf, false) {
        Ok(()) => {
            let _ = (
                sfs::unlinkat(shard1.as_raw_fd(), OsStr::new(p2), true),
                sfs::unlinkat(blobs_fd, OsStr::new(p1), true),
            );
            Ok(Some(st.st_size.max(0) as u64))
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Some(0)),
        Err(e) => Err(e.into()),
    }
}

fn abort_delete(
    db: Option<&MetaDb>,
    confirmed: &[BlobHash],
    hash: &BlobHash,
    err: anyhow::Error,
) -> anyhow::Error {
    if let Some(Err(rec)) = db.map(|db| db.delete_unreferenced_blobs(confirmed)) {
        crate::warn_log(&format!(
            "gc: reconciliation failed after unlink error: {rec}"
        ));
    }
    err.context(format!("failed to delete blob {hash}"))
}

fn delete_stale_staging(store: &BlobStore, entries: &[(OsString, u64)]) -> Result<(usize, u64)> {
    let fd = store.staging_fd();
    let (mut deleted, mut bytes) = (0usize, 0u64);
    for (name, size) in entries {
        match sfs::unlinkat(fd, name, false) {
            Ok(()) => {
                deleted += 1;
                bytes += *size;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok((deleted, bytes))
}

fn scan_blobs(
    store: &BlobStore,
    active: &HashSet<BlobHash>,
    now: DateTime<Utc>,
    grace: Duration,
) -> Result<(Vec<BlobHash>, u64, usize)> {
    let (mut orphans, mut bytes, mut scanned) = (Vec::new(), 0u64, 0usize);
    let root = store.blobs_fd();
    for s1 in sfs::read_dir_names(root)? {
        let l1 = s1.to_string_lossy().into_owned();
        let Some(d1) = open_shard(root, &s1, &l1)? else {
            continue;
        };
        for s2 in sfs::read_dir_names(d1.as_raw_fd())? {
            let l2 = format!("{l1}/{}", s2.to_string_lossy());
            let Some(d2) = open_shard(d1.as_raw_fd(), &s2, &l2)? else {
                continue;
            };
            for name in sfs::read_dir_names(d2.as_raw_fd())? {
                let Some((hash, st)) = blob_entry(d2.as_raw_fd(), &s1, &s2, &name)? else {
                    continue;
                };
                scanned += 1;
                if active.contains(&hash) || !expired(&st, now, grace) {
                    continue;
                }
                bytes += st.st_size.max(0) as u64;
                orphans.push(hash);
            }
        }
    }
    Ok((orphans, bytes, scanned))
}

fn blob_entry(
    fd: RawFd,
    s1: &OsStr,
    s2: &OsStr,
    name: &OsStr,
) -> Result<Option<(BlobHash, libc::stat)>> {
    let Some(hash) = name.to_str().and_then(|t| BlobHash::parse(t).ok()) else {
        return Ok(None);
    };
    let (p1, p2, _) = hash.shard_parts();
    if s1 != OsStr::new(p1) || s2 != OsStr::new(p2) {
        return Ok(None);
    }
    Ok(stat_opt(fd, name)?
        .filter(sfs::mode_is_file)
        .map(|st| (hash, st)))
}

fn scan_staging(
    store: &BlobStore,
    now: DateTime<Utc>,
    grace: Duration,
) -> Result<Vec<(OsString, u64)>> {
    let fd = store.staging_fd();
    let mut stale = Vec::new();
    for name in sfs::read_dir_names(fd)? {
        let Some(st) = stat_opt(fd, &name)? else {
            continue;
        };
        if sfs::mode_is_file(&st) && expired(&st, now, grace) {
            stale.push((name, st.st_size.max(0) as u64));
        }
    }
    Ok(stale)
}

fn open_shard(parent: RawFd, name: &OsStr, label: &str) -> Result<Option<OwnedFd>> {
    if !is_shard_name(name) {
        crate::warn_log(&format!("gc: skipping non-shard entry blobs/{label}"));
        return Ok(None);
    }
    let err = match sfs::openat_dir_nofollow(parent, name) {
        Ok(fd) => return Ok(Some(fd)),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => e,
    };
    if !sfs::is_no_follow_error(&err) {
        return Err(err.into());
    }
    crate::warn_log(&format!(
        "gc: skipping non-directory or symlink shard blobs/{label}"
    ));
    Ok(None)
}

fn is_shard_name(name: &OsStr) -> bool {
    name.to_str()
        .is_some_and(|s| s.len() == 2 && s.bytes().all(|b| b"0123456789abcdef".contains(&b)))
}

fn stat_opt(fd: RawFd, name: &OsStr) -> Result<Option<libc::stat>> {
    sfs::fstatat_nofollow(fd, name).map(Some).or_else(|e| {
        if e.kind() == ErrorKind::NotFound {
            Ok(None)
        } else {
            Err(e.into())
        }
    })
}

fn expired(st: &libc::stat, now: DateTime<Utc>, grace: Duration) -> bool {
    DateTime::<Utc>::from_timestamp(st.st_mtime, st.st_mtime_nsec.clamp(0, 999_999_999) as u32)
        .is_some_and(|m| now.signed_duration_since(m) >= grace)
}
