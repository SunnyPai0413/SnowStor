//! Safe Mark-and-Sweep garbage collection over S3-only state.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use snowstor_core::ACTIVE_FLAKE_KEY;

use crate::error::{StorageError, StorageResult};
use crate::object_store::validate_s3_object_key;
use crate::store::{
    SnowStore, BLOBS_PREFIX, FLAKE_HISTORY_PREFIX, OBJECTS_PREFIX, TREES_PREFIX, UPLOADS_PREFIX,
};

/// Options controlling a Mark-and-Sweep GC run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcOptions {
    /// Report keys that would be deleted without deleting anything.
    pub dry_run: bool,
    /// Optional grace-period override in seconds.
    pub grace_period_secs: Option<u64>,
    /// Optional clock override for deterministic tests.
    pub now_override: Option<DateTime<Utc>>,
    /// Allow destructive GC even when `meta/snow.flake` is missing.
    #[serde(default)]
    pub allow_empty_root: bool,
}

impl From<&GcOptions> for GcOptions {
    fn from(options: &GcOptions) -> Self {
        options.clone()
    }
}

/// Result of a Mark-and-Sweep GC run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcReport {
    /// Whether this was a dry run.
    pub dry_run: bool,
    /// Effective grace period in seconds.
    pub grace_period_secs: u64,
    /// Generations of all root flakes (active + retained history).
    pub root_flake_generations: Vec<u64>,
    /// Number of marked tree objects.
    pub marked_trees: usize,
    /// Number of marked manifest objects.
    pub marked_objects: usize,
    /// Number of marked blob objects.
    pub marked_blobs: usize,
    /// Number of marked retained flake history objects.
    pub marked_flake_histories: usize,
    /// Unmarked keys protected by the grace period.
    pub skipped_grace_period: Vec<String>,
    /// Keys actually deleted by this run.
    pub deleted_keys: Vec<String>,
    /// Keys that would be deleted in a dry run.
    pub would_delete_keys: Vec<String>,
}

impl SnowStore {
    /// Run Mark-and-Sweep GC.
    pub async fn gc(&self, options: impl Into<GcOptions>) -> StorageResult<GcReport> {
        run_gc(self, options.into()).await
    }

    /// Alias for [`SnowStore::gc`].
    pub async fn run_gc(&self, options: impl Into<GcOptions>) -> StorageResult<GcReport> {
        self.gc(options).await
    }
}

/// Run Mark-and-Sweep GC against `store`.
pub async fn run_gc(store: &SnowStore, options: impl Into<GcOptions>) -> StorageResult<GcReport> {
    let options = options.into();
    let _guard = store.flake_lock.lock().await;
    let now = options.now_override.unwrap_or_else(|| store.current_time());
    let grace_period_secs = options
        .grace_period_secs
        .unwrap_or(store.gc_config.grace_period_secs);

    let active_opt = store.load_flake_optional().await?;
    let (active, history_entries, root_flakes) = match active_opt {
        Some((active, _etag)) => {
            let (history_entries, root_flakes) = store.history_root_flakes(&active).await?;
            (Some(active), history_entries, root_flakes)
        }
        None => {
            if !options.allow_empty_root && store.archive_prefixes_have_objects().await? {
                return Err(StorageError::InvalidState(
                    "active meta/snow.flake is missing while archive data or history copies exist; refusing destructive GC"
                        .to_string(),
                ));
            }
            (None, Vec::new(), Vec::new())
        }
    };

    let mut root_flake_generations = Vec::new();
    if let Some(active_flake) = &active {
        root_flake_generations.push(active_flake.generation);
    }
    for entry in &history_entries {
        root_flake_generations.push(entry.generation);
    }
    root_flake_generations.sort_unstable();
    root_flake_generations.dedup();

    let mut marked_flake_histories = BTreeSet::new();
    for entry in &history_entries {
        marked_flake_histories.insert(entry.flake_key.as_str().to_string());
    }

    let (direct_objects, tree_keys) = store.root_direct_objects(&root_flakes).await?;
    let marked_trees: BTreeSet<String> = tree_keys
        .iter()
        .map(|tree_key| tree_key.as_str().to_string())
        .collect();
    // GC is an archive-wide maintenance walk over all active and retained
    // historical roots; it deliberately does not apply the per-request
    // `MAX_DAG_NODES` admission cap so that multiple large pinned trees can
    // never block garbage collection.
    let (reachable_objects, reachable_blobs) =
        store.collect_reachable_manifests(&direct_objects).await?;
    let marked_objects: BTreeSet<String> = reachable_objects
        .iter()
        .map(|snow_path| snow_path.s3_key())
        .collect();
    let marked_blobs: BTreeSet<String> = reachable_blobs.iter().map(|blob| blob.s3_key()).collect();

    let prefixes = [
        BLOBS_PREFIX,
        OBJECTS_PREFIX,
        TREES_PREFIX,
        FLAKE_HISTORY_PREFIX,
        UPLOADS_PREFIX,
    ];
    // Snapshot active upload protections both before and after listing
    // `.uploads/` and protect their union. An upload that was already in flight
    // before the list is captured by the first snapshot; one that started
    // between the first snapshot and the list is captured by the second. Either
    // way no active upload's staging parts or final target key can be swept.
    let active_uploads_before: BTreeSet<String> =
        store.active_upload_protections().into_iter().collect();
    let mut listed: BTreeMap<String, (Option<DateTime<Utc>>, &'static str)> = BTreeMap::new();
    for prefix in prefixes {
        for summary in store.store.list_objects(prefix).await? {
            if !summary.key.starts_with(prefix) || validate_s3_object_key(&summary.key).is_err() {
                return Err(StorageError::InvalidState(format!(
                    "refusing to sweep malformed key {:?} returned for prefix {prefix:?}",
                    summary.key
                )));
            }
            listed
                .entry(summary.key)
                .or_insert((summary.last_modified, prefix));
        }
    }
    let active_uploads_after: BTreeSet<String> =
        store.active_upload_protections().into_iter().collect();
    let mut active_upload_protections = active_uploads_before;
    active_upload_protections.extend(active_uploads_after);

    let mut skipped_grace_period = Vec::new();
    let mut deleted_keys = Vec::new();
    let mut would_delete_keys = Vec::new();

    for (key, (last_modified, scanned_prefix)) in listed {
        if !key.starts_with(scanned_prefix) || validate_s3_object_key(&key).is_err() {
            return Err(StorageError::InvalidState(format!(
                "refusing to sweep malformed key {key:?} outside scanned prefix {scanned_prefix:?}"
            )));
        }
        let marked = key == ACTIVE_FLAKE_KEY
            || marked_flake_histories.contains(&key)
            || marked_trees.contains(&key)
            || marked_objects.contains(&key)
            || marked_blobs.contains(&key);
        if marked {
            continue;
        }

        // Live upload staging prefixes and exact staging target keys are always
        // protected, even when the configured grace period is zero.
        if key.starts_with(UPLOADS_PREFIX)
            && active_upload_protections.iter().any(|protected| {
                (protected.ends_with('/') && key.starts_with(protected.as_str()))
                    || key == protected.as_str()
            })
        {
            skipped_grace_period.push(key);
            continue;
        }

        let protected = match last_modified {
            None => true,
            Some(last_modified) => {
                let age = now.signed_duration_since(last_modified);
                match age.num_nanoseconds() {
                    Some(nanos) => {
                        i128::from(nanos) < i128::from(grace_period_secs) * 1_000_000_000_i128
                    }
                    None => age < chrono::Duration::zero(),
                }
            }
        };
        if protected {
            skipped_grace_period.push(key);
            continue;
        }

        if options.dry_run {
            would_delete_keys.push(key);
        } else {
            match store.store.delete_object(&key).await {
                Ok(()) => deleted_keys.push(key),
                Err(StorageError::NotFound(_)) => {}
                Err(err) => return Err(err),
            }
        }
    }

    Ok(GcReport {
        dry_run: options.dry_run,
        grace_period_secs,
        root_flake_generations,
        marked_trees: marked_trees.len(),
        marked_objects: marked_objects.len(),
        marked_blobs: marked_blobs.len(),
        marked_flake_histories: marked_flake_histories.len(),
        skipped_grace_period,
        deleted_keys,
        would_delete_keys,
    })
}
