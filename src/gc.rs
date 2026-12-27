//! Pure-filesystem mark-and-sweep garbage collection for local blobs.
use std::collections::BTreeSet;
use std::io::ErrorKind as EK;
use std::path::Path;
use std::time::SystemTime;

use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::config::{DEFAULT_ORPHAN_GRACE_SECS, DEFAULT_STAGING_GRACE_SECS};
use crate::db::MetaDb;
use crate::fs::BlobStore;
use crate::model::BlobHash;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcOptions {
    pub file_grace_secs: u64,
    pub staging_grace_secs: u64,
    pub dry_run: bool,
}
impl Default for GcOptions {
    fn default() -> Self {
        Self {
            file_grace_secs: DEFAULT_ORPHAN_GRACE_SECS,
            staging_grace_secs: DEFAULT_STAGING_GRACE_SECS,
            dry_run: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReport {
    pub dry_run: bool,
    pub file_grace_secs: u64,
    pub staging_grace_secs: u64,
    pub active_blobs: usize,
    pub deleted: Vec<String>,
    pub would_delete: Vec<String>,
    pub protected: Vec<String>,
    pub skipped: Vec<String>,
}

impl GcReport {
    /// Extract all `BlobHash` values deleted under `blobs/` during this GC run.
    pub fn deleted_blob_hashes(&self) -> Vec<BlobHash> {
        self.deleted
            .iter()
            .filter_map(|rel| rel.strip_prefix("blobs/"))
            .filter_map(|rest| rest.rsplit('/').next())
            .filter_map(|name| BlobHash::parse(name).ok())
            .collect()
    }
}

struct Scanner {
    now: DateTime<Utc>,
    dry_run: bool,
    deleted: BTreeSet<String>,
    would: BTreeSet<String>,
    protected: BTreeSet<String>,
    skipped: BTreeSet<String>,
}
impl Scanner {
    fn new(dry_run: bool) -> Self {
        Self {
            now: Utc::now(),
            dry_run,
            deleted: BTreeSet::new(),
            would: BTreeSet::new(),
            protected: BTreeSet::new(),
            skipped: BTreeSet::new(),
        }
    }
    fn record(&mut self, root: &Path, path: &Path, young: bool) -> Result<()> {
        let rel = rel_label(root, path);
        if young {
            self.protected.insert(rel);
        } else if self.dry_run {
            self.would.insert(rel);
        } else {
            match std::fs::remove_file(path) {
                Ok(()) => {
                    self.deleted.insert(rel);
                }
                Err(e) if e.kind() == EK::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
    fn scan_blobs(
        &mut self,
        root: &Path,
        blobs: &Path,
        active: &BTreeSet<BlobHash>,
        grace: Duration,
    ) -> Result<()> {
        let shards1 = match read_dir_sorted(blobs) {
            Ok(v) => v,
            Err(e) if e.kind() == EK::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        for s1 in shards1 {
            let p1 = s1.path();
            let n1 = s1.file_name();
            let Some(n1s) = n1.to_str() else {
                self.skipped.insert(rel_label(root, &p1));
                continue;
            };
            if !s1.file_type()?.is_dir() || !is_shard(n1s) {
                self.skipped.insert(rel_label(root, &p1));
                continue;
            }
            for s2 in read_dir_sorted(&p1)? {
                let p2 = s2.path();
                let n2 = s2.file_name();
                let Some(n2s) = n2.to_str() else {
                    self.skipped.insert(rel_label(root, &p2));
                    continue;
                };
                if !s2.file_type()?.is_dir() || !is_shard(n2s) {
                    self.skipped.insert(rel_label(root, &p2));
                    continue;
                }
                for entry in read_dir_sorted(&p2)? {
                    let path = entry.path();
                    let rel = rel_label(root, &path);
                    if !entry.file_type()?.is_file() {
                        self.skipped.insert(rel);
                        continue;
                    }
                    let name = entry.file_name();
                    let Some(name_s) = name.to_str() else {
                        self.skipped.insert(rel);
                        continue;
                    };
                    let Ok(hash) = BlobHash::parse(name_s) else {
                        self.skipped.insert(rel);
                        continue;
                    };
                    let hex = hash.hex();
                    if &hex[0..2] != n1s || &hex[2..4] != n2s || active.contains(&hash) {
                        self.skipped.insert(rel);
                        continue;
                    }
                    let mtime = entry.metadata().ok().and_then(|m| m.modified().ok());
                    self.record(root, &path, within_grace(mtime, self.now, grace))?;
                }
            }
        }
        Ok(())
    }
    fn scan_staging(&mut self, root: &Path, staging: &Path, grace: Duration) -> Result<()> {
        let entries = match read_dir_sorted(staging) {
            Ok(v) => v,
            Err(e) if e.kind() == EK::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        for entry in entries {
            let path = entry.path();
            let rel = rel_label(root, &path);
            if !entry.file_type()?.is_file() {
                self.skipped.insert(rel);
                continue;
            }
            let mtime = entry.metadata().ok().and_then(|m| m.modified().ok());
            self.record(root, &path, within_grace(mtime, self.now, grace))?;
        }
        Ok(())
    }
}

pub fn run_blob_gc<I, S>(store: &BlobStore, active_blobs: I, options: GcOptions) -> Result<GcReport>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut active = BTreeSet::new();
    for raw in active_blobs {
        active.insert(BlobHash::parse(raw.as_ref())?);
    }
    let root = store.data_root();
    let mut scanner = Scanner::new(options.dry_run);
    scanner.scan_blobs(
        root,
        &store.blobs_root(),
        &active,
        duration(options.file_grace_secs),
    )?;
    scanner.scan_staging(
        root,
        &store.staging_root(),
        duration(options.staging_grace_secs),
    )?;
    Ok(GcReport {
        dry_run: options.dry_run,
        file_grace_secs: options.file_grace_secs,
        staging_grace_secs: options.staging_grace_secs,
        active_blobs: active.len(),
        deleted: scanner.deleted.into_iter().collect(),
        would_delete: scanner.would.into_iter().collect(),
        protected: scanner.protected.into_iter().collect(),
        skipped: scanner.skipped.into_iter().collect(),
    })
}

/// Run filesystem blob GC coordinated with `MetaDb`: after deleting physical
/// orphan blobs on disk, synchronize SQLite by removing deleted/missing inactive
/// rows from `blobs` and `mirror_state` so Mirror sources never skip re-ingestion.
pub fn run_gc_with_db(db: &MetaDb, store: &BlobStore, options: GcOptions) -> Result<GcReport> {
    let active = db.active_blob_hashes()?;
    let report = run_blob_gc(store, active.iter(), options.clone())?;
    if !options.dry_run {
        let mut stale_hashes: BTreeSet<BlobHash> =
            report.deleted_blob_hashes().into_iter().collect();
        for hash in db.list_inactive_blob_hashes()? {
            if !store.resolve_path(&hash).exists() {
                stale_hashes.insert(hash);
            }
        }
        if !stale_hashes.is_empty() {
            let to_delete: Vec<BlobHash> = stale_hashes.into_iter().collect();
            db.delete_inactive_blobs(&to_delete)?;
        }
    }
    Ok(report)
}

fn duration(secs: u64) -> Duration {
    Duration::seconds(secs.min((i64::MAX / 1000) as u64) as i64)
}
fn read_dir_sorted(dir: &Path) -> std::io::Result<Vec<std::fs::DirEntry>> {
    let mut entries: Vec<_> = std::fs::read_dir(dir)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|e| e.file_name());
    Ok(entries)
}
fn is_shard(s: &str) -> bool {
    s.len() == 2
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
fn within_grace(modified: Option<SystemTime>, now: DateTime<Utc>, grace: Duration) -> bool {
    let Some(m) = modified else {
        return true;
    };
    now.signed_duration_since(DateTime::<Utc>::from(m)) < grace
}
fn rel_label(root: &Path, path: &Path) -> String {
    path.strip_prefix(root)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/")
}
