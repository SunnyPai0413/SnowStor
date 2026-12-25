//! Integrity scrubber for live S3 objects and flake history.

use std::collections::{BTreeSet, HashSet, VecDeque};

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use snowstor_core::{
    sha256_bytes, CoreError, FsTree, Manifest, SnowFlake, SnowPath, MAX_DAG_DEPTH,
};

use crate::error::{StorageError, StorageResult};
use crate::store::SnowStore;

/// A single corrupted or missing item found during scrubbing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorruptedItem {
    /// Item kind (`blob`, `object`, `tree`, or `flake_history`).
    pub kind: String,
    /// S3 key of the corrupted item.
    pub key: String,
    /// Expected digest.
    pub expected: String,
    /// Actual digest when bytes were readable.
    pub actual: String,
    /// Human-readable error description.
    pub error: String,
}

/// Result of an integrity scrub run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScrubReport {
    /// Number of live blobs checked.
    pub checked_blobs: usize,
    /// Number of live manifests checked.
    pub checked_objects: usize,
    /// Number of live trees checked.
    pub checked_trees: usize,
    /// Number of retained history flakes checked.
    pub checked_history_flakes: usize,
    /// Corrupted items discovered.
    pub corrupted: Vec<CorruptedItem>,
    /// True when no corruption was found.
    pub ok: bool,
}

impl SnowStore {
    /// Run an integrity scrub over all live objects reachable from active and
    /// retained flake roots.
    pub async fn scrub(&self) -> StorageResult<ScrubReport> {
        run_scrub(self).await
    }

    /// Alias for [`SnowStore::scrub`].
    pub async fn scrub_integrity(&self) -> StorageResult<ScrubReport> {
        self.scrub().await
    }
}

/// Run an integrity scrub against `store`.
pub async fn run_scrub(store: &SnowStore) -> StorageResult<ScrubReport> {
    let Some((active, _etag)) = store.load_flake_optional().await? else {
        if store.archive_prefixes_have_objects().await? {
            return Err(StorageError::MissingActiveFlake(
                "active meta/snow.flake is missing while archive data or history exists"
                    .to_string(),
            ));
        }
        return Ok(ScrubReport {
            checked_blobs: 0,
            checked_objects: 0,
            checked_trees: 0,
            checked_history_flakes: 0,
            corrupted: Vec::new(),
            ok: true,
        });
    };

    let mut checked_blobs = 0usize;
    let mut checked_objects = 0usize;
    let mut checked_trees = 0usize;
    let mut checked_history_flakes = 0usize;
    let mut corrupted: Vec<CorruptedItem> = Vec::new();

    let mut root_flakes = vec![active.clone()];
    let history_entries = store.retained_history_entries(&active);
    for entry in &history_entries {
        checked_history_flakes += 1;
        let key = entry.flake_key.as_str().to_string();
        match store.store.get_object(&key).await {
            Ok(response) => {
                let actual = sha256_bytes(&response.body);
                if actual != *entry.flake_key.digest() {
                    corrupted.push(CorruptedItem {
                        kind: "flake_history".to_string(),
                        key,
                        expected: entry.flake_key.digest().as_str().to_string(),
                        actual: actual.as_str().to_string(),
                        error: "digest mismatch".to_string(),
                    });
                    continue;
                }
                match SnowFlake::from_verified_history_bytes(&response.body, &entry.flake_key) {
                    Ok(flake) => root_flakes.push(flake),
                    Err(err) => corrupted.push(CorruptedItem {
                        kind: "flake_history".to_string(),
                        key,
                        expected: entry.flake_key.digest().as_str().to_string(),
                        actual: actual.as_str().to_string(),
                        error: err.to_string(),
                    }),
                }
            }
            Err(StorageError::NotFound(_)) => corrupted.push(CorruptedItem {
                kind: "flake_history".to_string(),
                key,
                expected: entry.flake_key.digest().as_str().to_string(),
                actual: String::new(),
                error: "not found".to_string(),
            }),
            Err(err) => return Err(err),
        }
    }

    let mut tree_keys = BTreeSet::new();
    let mut direct_objects = BTreeSet::new();
    for flake in &root_flakes {
        tree_keys.extend(flake.all_pinned_tree_keys());
        direct_objects.extend(flake.all_pinned_objects());
    }

    for tree_key in &tree_keys {
        checked_trees += 1;
        let key = tree_key.as_str();
        match store.store.get_object(key).await {
            Ok(response) => {
                let actual = sha256_bytes(&response.body);
                if actual != *tree_key.digest() {
                    corrupted.push(CorruptedItem {
                        kind: "tree".to_string(),
                        key: key.to_string(),
                        expected: tree_key.digest().as_str().to_string(),
                        actual: actual.as_str().to_string(),
                        error: "digest mismatch".to_string(),
                    });
                    continue;
                }
                match FsTree::from_verified_bytes(&response.body, tree_key) {
                    Ok(tree) => {
                        direct_objects.extend(tree.entries.values().cloned());
                    }
                    Err(err) => corrupted.push(CorruptedItem {
                        kind: "tree".to_string(),
                        key: key.to_string(),
                        expected: tree_key.digest().as_str().to_string(),
                        actual: actual.as_str().to_string(),
                        error: err.to_string(),
                    }),
                }
            }
            Err(StorageError::NotFound(_)) => corrupted.push(CorruptedItem {
                kind: "tree".to_string(),
                key: key.to_string(),
                expected: tree_key.digest().as_str().to_string(),
                actual: String::new(),
                error: "not found".to_string(),
            }),
            Err(err) => return Err(err),
        }
    }

    // Archive-wide maintenance walk across all active and retained historical
    // roots. The shared visited set keeps the traversal cycle-safe, and
    // MAX_DAG_DEPTH bounds depth; the per-request MAX_DAG_NODES admission cap
    // is deliberately not applied here so multiple large pinned trees never
    // block scrubbing.
    let mut queue: VecDeque<(SnowPath, usize)> = direct_objects
        .iter()
        .cloned()
        .map(|snow_path| (snow_path, 1))
        .collect();
    let mut visited_objects: HashSet<SnowPath> = HashSet::new();
    let mut blobs = BTreeSet::new();
    while let Some((snow_path, depth)) = queue.pop_front() {
        if depth > MAX_DAG_DEPTH {
            return Err(StorageError::Core(CoreError::Validation));
        }
        if !visited_objects.insert(snow_path.clone()) {
            continue;
        }
        checked_objects += 1;
        let key = snow_path.s3_key();
        match store.store.get_object(&key).await {
            Ok(response) => {
                let actual = sha256_bytes(&response.body);
                if actual != *snow_path.digest() {
                    corrupted.push(CorruptedItem {
                        kind: "object".to_string(),
                        key,
                        expected: snow_path.digest().as_str().to_string(),
                        actual: actual.as_str().to_string(),
                        error: "digest mismatch".to_string(),
                    });
                    continue;
                }
                match Manifest::from_verified_snow_path(&response.body, &snow_path) {
                    Ok(manifest) => {
                        blobs.extend(manifest.referenced_blobs());
                        let child_depth = depth.saturating_add(1);
                        for child in manifest.referenced_objects() {
                            if !visited_objects.contains(&child) {
                                if child_depth > MAX_DAG_DEPTH {
                                    return Err(StorageError::Core(CoreError::Validation));
                                }
                                queue.push_back((child, child_depth));
                            }
                        }
                    }
                    Err(err) => corrupted.push(CorruptedItem {
                        kind: "object".to_string(),
                        key,
                        expected: snow_path.digest().as_str().to_string(),
                        actual: actual.as_str().to_string(),
                        error: err.to_string(),
                    }),
                }
            }
            Err(StorageError::NotFound(_)) => corrupted.push(CorruptedItem {
                kind: "object".to_string(),
                key,
                expected: snow_path.digest().as_str().to_string(),
                actual: String::new(),
                error: "not found".to_string(),
            }),
            Err(err) => return Err(err),
        }
    }

    for blob in &blobs {
        checked_blobs += 1;
        let key = blob.s3_key();
        match store.store.get_object_stream(&key).await {
            Ok(response) => {
                let mut hasher = Sha256::new();
                let mut body = response.body;
                let mut stream_error: Option<StorageError> = None;
                while let Some(chunk) = body.next().await {
                    match chunk {
                        Ok(bytes) => hasher.update(&bytes),
                        Err(err) => {
                            stream_error = Some(err);
                            break;
                        }
                    }
                }
                if let Some(err) = stream_error {
                    return Err(err);
                }
                let actual = hex::encode(hasher.finalize());
                if actual != blob.hex() {
                    corrupted.push(CorruptedItem {
                        kind: "blob".to_string(),
                        key,
                        expected: blob.hex().to_string(),
                        actual,
                        error: "digest mismatch".to_string(),
                    });
                }
            }
            Err(StorageError::NotFound(_)) => corrupted.push(CorruptedItem {
                kind: "blob".to_string(),
                key,
                expected: blob.hex().to_string(),
                actual: String::new(),
                error: "not found".to_string(),
            }),
            Err(err) => return Err(err),
        }
    }

    let ok = corrupted.is_empty();
    Ok(ScrubReport {
        checked_blobs,
        checked_objects,
        checked_trees,
        checked_history_flakes,
        corrupted,
        ok,
    })
}

/// Free-function alias for [`run_scrub`].
pub async fn scrub(store: &SnowStore) -> StorageResult<ScrubReport> {
    run_scrub(store).await
}
