//! The mutable `SnowFlake` root pointer, pinned trees/objects, and history.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::canonical::{sha256_bytes, to_canonical_json_bytes};
use crate::error::{CoreError, CoreResult};
use crate::manifest::SCHEMA_VERSION;
use crate::path::{FlakeHistoryKey, Sha256Hex, SnowPath, TreeKey};

/// S3 key of the active mutable `SnowFlake`.
pub const ACTIVE_FLAKE_KEY: &str = "meta/snow.flake";

/// An immutable historical flake snapshot entry retained in `SnowFlake.history`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlakeHistoryEntry {
    /// Monotonically increasing flake generation.
    pub generation: u64,
    /// S3 key of the immutable historical snapshot.
    pub flake_key: FlakeHistoryKey,
    /// Timestamp associated with the snapshot.
    pub timestamp: DateTime<Utc>,
}

/// A retained historical snapshot of a pinned tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedTreeHistory {
    /// Generation at which this tree snapshot was pinned.
    pub generation: u64,
    /// Persisted tree key.
    pub tree_key: TreeKey,
    /// Timestamp of the snapshot.
    pub timestamp: DateTime<Utc>,
}

/// A tree currently pinned in the active `SnowFlake`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedTree {
    /// Generation at which the active tree key was pinned.
    pub generation: u64,
    /// Active persisted tree key.
    pub tree_key: TreeKey,
    /// Retained historical tree snapshots.
    #[serde(default)]
    pub history: Vec<PinnedTreeHistory>,
}

impl PinnedTree {
    /// Record a history entry, keeping the newest `retention` entries sorted
    /// by generation ascending.
    ///
    /// When `retention` is zero the history is cleared while `self.tree_key`
    /// remains the active tree.
    pub fn record_history_entry(&mut self, entry: PinnedTreeHistory, retention: usize) {
        self.history.push(entry);
        self.history.sort_by_key(|item| item.generation);
        if retention == 0 {
            self.history.clear();
        } else if self.history.len() > retention {
            let excess = self.history.len() - retention;
            self.history.drain(0..excess);
        }
    }
}

/// A directly pinned snow object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedObject {
    /// Timestamp at which the object was pinned.
    pub pinned_at: DateTime<Utc>,
}

/// The global mutable `SnowFlake` root entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnowFlake {
    /// Schema version; must be [`SCHEMA_VERSION`].
    pub schema_version: u32,
    /// Monotonically increasing generation.
    pub generation: u64,
    /// Last update timestamp.
    pub updated_at: DateTime<Utc>,
    /// Pinned trees keyed by explicit tree identifier.
    pub pinned_trees: BTreeMap<String, PinnedTree>,
    /// Directly pinned snow objects.
    pub pinned_objects: BTreeMap<SnowPath, PinnedObject>,
    /// Retained immutable history snapshots.
    pub history: Vec<FlakeHistoryEntry>,
}

impl SnowFlake {
    /// Create an empty flake at generation 0 with `now` as its timestamp.
    pub fn empty(now: DateTime<Utc>) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            generation: 0,
            updated_at: now,
            pinned_trees: BTreeMap::new(),
            pinned_objects: BTreeMap::new(),
            history: Vec::new(),
        }
    }

    /// Validate structural invariants of the flake.
    pub fn validate(&self) -> CoreResult<()> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(CoreError::Validation);
        }

        let mut previous_generation: Option<u64> = None;
        for entry in &self.history {
            if entry.generation > self.generation {
                return Err(CoreError::Validation);
            }
            if entry.flake_key.generation() != entry.generation {
                return Err(CoreError::Validation);
            }
            if let Some(previous) = previous_generation {
                if entry.generation <= previous {
                    return Err(CoreError::Validation);
                }
            }
            previous_generation = Some(entry.generation);
        }

        for (tree_id, pinned) in &self.pinned_trees {
            if tree_id.is_empty() {
                return Err(CoreError::Validation);
            }
            if pinned.generation > self.generation {
                return Err(CoreError::Validation);
            }
            let mut previous_generation: Option<u64> = None;
            for entry in &pinned.history {
                if entry.generation > pinned.generation {
                    return Err(CoreError::Validation);
                }
                if let Some(previous) = previous_generation {
                    if entry.generation <= previous {
                        return Err(CoreError::Validation);
                    }
                }
                previous_generation = Some(entry.generation);
            }
        }

        Ok(())
    }

    /// Serialize the flake to canonical compact UTF-8 JSON bytes.
    pub fn canonical_bytes(&self) -> CoreResult<Vec<u8>> {
        to_canonical_json_bytes(self)
    }

    /// Compute the canonical flake digest.
    pub fn digest(&self) -> CoreResult<Sha256Hex> {
        Ok(sha256_bytes(&self.canonical_bytes()?))
    }

    /// Parse and validate a flake from canonical JSON bytes.
    ///
    /// Persisted flake bytes must be exactly the canonical serialization;
    /// pretty-printed or otherwise non-canonical bytes are rejected with
    /// [`CoreError::Validation`].
    pub fn from_bytes(bytes: &[u8]) -> CoreResult<Self> {
        let flake: SnowFlake =
            serde_json::from_slice(bytes).map_err(|_| CoreError::Serialization)?;
        flake.validate()?;
        if flake.canonical_bytes()? != bytes {
            return Err(CoreError::Validation);
        }
        Ok(flake)
    }

    /// Verify bytes against an immutable history key and parse the flake.
    ///
    /// Verifies `sha256(bytes) == expected_key.digest()`, then parses and
    /// validates the flake (including canonical byte verification), and
    /// finally checks that its generation matches `expected_key.generation()`.
    pub fn from_verified_history_bytes(
        bytes: &[u8],
        expected_key: &FlakeHistoryKey,
    ) -> CoreResult<Self> {
        let actual = sha256_bytes(bytes);
        if actual != *expected_key.digest() {
            return Err(CoreError::DigestMismatch);
        }
        let flake = Self::from_bytes(bytes)?;
        if flake.generation != expected_key.generation() {
            return Err(CoreError::Validation);
        }
        Ok(flake)
    }

    /// Collect every pinned tree key, including retained tree history keys.
    pub fn all_pinned_tree_keys(&self) -> BTreeSet<TreeKey> {
        let mut keys = BTreeSet::new();
        for pinned in self.pinned_trees.values() {
            keys.insert(pinned.tree_key.clone());
            for history in &pinned.history {
                keys.insert(history.tree_key.clone());
            }
        }
        keys
    }

    /// Collect every directly pinned snow object path.
    pub fn all_pinned_objects(&self) -> BTreeSet<SnowPath> {
        self.pinned_objects.keys().cloned().collect()
    }

    /// Record a history entry, keeping the newest `retention` entries sorted
    /// by generation ascending.
    pub fn record_history_entry(&mut self, entry: FlakeHistoryEntry, retention: usize) {
        self.history.push(entry);
        self.history.sort_by_key(|item| item.generation);
        if retention == 0 {
            self.history.clear();
        } else if self.history.len() > retention {
            let excess = self.history.len() - retention;
            self.history.drain(0..excess);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    const GOLDEN_FLAKE: &str = concat!(
        r#"{"generation":1,"#,
        r#""history":[{"flake_key":"meta/flake-history/v00000000000000000001-sha256-3333333333333333333333333333333333333333333333333333333333333333.flake.json","generation":1,"timestamp":"2026-12-24T00:00:00Z"}],"#,
        r#""pinned_objects":{"sha256-4444444444444444444444444444444444444444444444444444444444444444-raw":{"pinned_at":"2026-12-24T00:00:00Z"}},"#,
        r#""pinned_trees":{"main":{"generation":1,"history":[{"generation":1,"timestamp":"2026-12-24T00:00:00Z","tree_key":"meta/trees/sha256-2222222222222222222222222222222222222222222222222222222222222222.jsonl"}],"tree_key":"meta/trees/sha256-2222222222222222222222222222222222222222222222222222222222222222.jsonl"}},"#,
        r#""schema_version":1,"#,
        r#""updated_at":"2026-12-24T00:00:00Z"}"#
    );
    const GOLDEN_FLAKE_DIGEST: &str =
        "e695e3f9ae5581297ef1e51491cce2512984214c6baff48f7172018c7e4b0107";

    fn timestamp() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 0).unwrap()
    }

    fn digest(ch: char) -> Sha256Hex {
        Sha256Hex::from_hex(&ch.to_string().repeat(64)).unwrap()
    }

    fn golden_flake(reverse: bool) -> SnowFlake {
        let tree_key = TreeKey::new(digest('2'), crate::tree::TreeCompression::None);
        let history_entry = FlakeHistoryEntry {
            generation: 1,
            flake_key: FlakeHistoryKey::new(1, digest('3')),
            timestamp: timestamp(),
        };
        let pinned_tree = PinnedTree {
            generation: 1,
            tree_key: tree_key.clone(),
            history: vec![PinnedTreeHistory {
                generation: 1,
                tree_key,
                timestamp: timestamp(),
            }],
        };
        let pinned_object_path =
            SnowPath::parse(&format!("sha256-{}-raw", "4".repeat(64))).unwrap();
        let pinned_object = PinnedObject {
            pinned_at: timestamp(),
        };

        let mut pinned_trees = BTreeMap::new();
        let mut pinned_objects = BTreeMap::new();
        if reverse {
            pinned_objects.insert(pinned_object_path, pinned_object);
            pinned_trees.insert("main".to_string(), pinned_tree);
        } else {
            pinned_trees.insert("main".to_string(), pinned_tree);
            pinned_objects.insert(pinned_object_path, pinned_object);
        }

        SnowFlake {
            schema_version: SCHEMA_VERSION,
            generation: 1,
            updated_at: timestamp(),
            pinned_trees,
            pinned_objects,
            history: vec![history_entry],
        }
    }

    #[test]
    fn golden_canonical_bytes_and_digest() {
        let flake = golden_flake(false);
        let canonical = flake.canonical_bytes().unwrap();
        assert_eq!(String::from_utf8(canonical.clone()).unwrap(), GOLDEN_FLAKE);
        assert_eq!(flake.digest().unwrap().as_str(), GOLDEN_FLAKE_DIGEST);

        let reversed = golden_flake(true);
        assert_eq!(reversed.canonical_bytes().unwrap(), canonical);
        assert_eq!(reversed.digest().unwrap().as_str(), GOLDEN_FLAKE_DIGEST);
    }

    #[test]
    fn empty_flake_defaults() {
        let flake = SnowFlake::empty(timestamp());
        assert_eq!(flake.schema_version, SCHEMA_VERSION);
        assert_eq!(flake.generation, 0);
        assert_eq!(flake.updated_at, timestamp());
        assert!(flake.pinned_trees.is_empty());
        assert!(flake.pinned_objects.is_empty());
        assert!(flake.history.is_empty());
    }

    #[test]
    fn history_retention_trims_to_newest_sorted_ascending() {
        let mut flake = SnowFlake::empty(timestamp());
        for generation in 1..=25u64 {
            let entry = FlakeHistoryEntry {
                generation,
                flake_key: FlakeHistoryKey::new(generation, digest('a')),
                timestamp: timestamp(),
            };
            flake.record_history_entry(entry, 20);
        }
        assert_eq!(flake.history.len(), 20);
        let generations: Vec<u64> = flake.history.iter().map(|entry| entry.generation).collect();
        assert_eq!(generations, (6..=25).collect::<Vec<_>>());

        let mut custom = SnowFlake::empty(timestamp());
        for generation in [5u64, 2, 4, 1, 3] {
            custom.record_history_entry(
                FlakeHistoryEntry {
                    generation,
                    flake_key: FlakeHistoryKey::new(generation, digest('b')),
                    timestamp: timestamp(),
                },
                3,
            );
        }
        let generations: Vec<u64> = custom
            .history
            .iter()
            .map(|entry| entry.generation)
            .collect();
        assert_eq!(generations, vec![3, 4, 5]);

        let mut zero = SnowFlake::empty(timestamp());
        zero.record_history_entry(
            FlakeHistoryEntry {
                generation: 1,
                flake_key: FlakeHistoryKey::new(1, digest('c')),
                timestamp: timestamp(),
            },
            0,
        );
        assert!(zero.history.is_empty());
    }

    #[test]
    fn from_verified_history_bytes_checks_digest_and_generation() {
        let flake = golden_flake(false);
        let bytes = flake.canonical_bytes().unwrap();
        let key = FlakeHistoryKey::new(flake.generation, flake.digest().unwrap());
        let parsed = SnowFlake::from_verified_history_bytes(&bytes, &key).unwrap();
        assert_eq!(parsed, flake);

        let wrong_digest_key = FlakeHistoryKey::new(1, digest('f'));
        assert_eq!(
            SnowFlake::from_verified_history_bytes(&bytes, &wrong_digest_key),
            Err(CoreError::DigestMismatch)
        );

        let wrong_generation_key = FlakeHistoryKey::new(2, flake.digest().unwrap());
        assert_eq!(
            SnowFlake::from_verified_history_bytes(&bytes, &wrong_generation_key),
            Err(CoreError::Validation)
        );

        let mut corrupted = bytes.clone();
        corrupted.push(b' ');
        assert_eq!(
            SnowFlake::from_verified_history_bytes(&corrupted, &key),
            Err(CoreError::DigestMismatch)
        );

        assert_eq!(
            SnowFlake::from_bytes(b"not json"),
            Err(CoreError::Serialization)
        );
    }

    #[test]
    fn validation_rejects_invalid_history_and_pinned_trees() {
        // Golden flake is valid.
        assert_eq!(golden_flake(false).validate(), Ok(()));

        // Duplicate history generation is rejected.
        let mut duplicate = golden_flake(false);
        duplicate.history.push(duplicate.history[0].clone());
        assert_eq!(duplicate.validate(), Err(CoreError::Validation));

        // Descending history generations are rejected.
        let mut descending = golden_flake(false);
        descending.generation = 2;
        descending.history = vec![
            FlakeHistoryEntry {
                generation: 2,
                flake_key: FlakeHistoryKey::new(2, digest('3')),
                timestamp: timestamp(),
            },
            FlakeHistoryEntry {
                generation: 1,
                flake_key: FlakeHistoryKey::new(1, digest('3')),
                timestamp: timestamp(),
            },
        ];
        assert_eq!(descending.validate(), Err(CoreError::Validation));

        // History entry newer than the flake itself is rejected.
        let mut future = golden_flake(false);
        future.history.push(FlakeHistoryEntry {
            generation: 2,
            flake_key: FlakeHistoryKey::new(2, digest('4')),
            timestamp: timestamp(),
        });
        assert_eq!(future.validate(), Err(CoreError::Validation));

        // History entry whose key generation disagrees is rejected.
        let mut key_mismatch = golden_flake(false);
        key_mismatch.history = vec![FlakeHistoryEntry {
            generation: 1,
            flake_key: FlakeHistoryKey::new(2, digest('3')),
            timestamp: timestamp(),
        }];
        assert_eq!(key_mismatch.validate(), Err(CoreError::Validation));

        // Pinned tree generation newer than the flake is rejected.
        let mut pinned_future = golden_flake(false);
        pinned_future
            .pinned_trees
            .get_mut("main")
            .unwrap()
            .generation = 2;
        assert_eq!(pinned_future.validate(), Err(CoreError::Validation));

        // Pinned history entry newer than its pinned tree is rejected.
        let mut pinned_history_future = golden_flake(false);
        pinned_history_future
            .pinned_trees
            .get_mut("main")
            .unwrap()
            .history
            .push(PinnedTreeHistory {
                generation: 2,
                tree_key: TreeKey::new(digest('2'), crate::tree::TreeCompression::None),
                timestamp: timestamp(),
            });
        assert_eq!(pinned_history_future.validate(), Err(CoreError::Validation));

        // Duplicate/non-ascending pinned history generations are rejected.
        let mut pinned_history_duplicate = golden_flake(false);
        pinned_history_duplicate
            .pinned_trees
            .get_mut("main")
            .unwrap()
            .history
            .push(PinnedTreeHistory {
                generation: 1,
                tree_key: TreeKey::new(digest('2'), crate::tree::TreeCompression::None),
                timestamp: timestamp(),
            });
        assert_eq!(
            pinned_history_duplicate.validate(),
            Err(CoreError::Validation)
        );

        // Empty tree identifiers are rejected.
        let mut empty_tree_id = golden_flake(false);
        let pinned = empty_tree_id.pinned_trees.remove("main").unwrap();
        empty_tree_id.pinned_trees.insert(String::new(), pinned);
        assert_eq!(empty_tree_id.validate(), Err(CoreError::Validation));
    }

    #[test]
    fn pinned_tree_record_history_entry_sorts_and_trims() {
        let tree_key = TreeKey::new(digest('2'), crate::tree::TreeCompression::None);
        let mut pinned = PinnedTree {
            generation: 5,
            tree_key: tree_key.clone(),
            history: Vec::new(),
        };
        for generation in [3u64, 1, 4, 2] {
            pinned.record_history_entry(
                PinnedTreeHistory {
                    generation,
                    tree_key: tree_key.clone(),
                    timestamp: timestamp(),
                },
                2,
            );
        }
        let generations: Vec<u64> = pinned.history.iter().map(|item| item.generation).collect();
        assert_eq!(generations, vec![3, 4]);
        assert_eq!(pinned.tree_key, tree_key);

        pinned.record_history_entry(
            PinnedTreeHistory {
                generation: 5,
                tree_key: tree_key.clone(),
                timestamp: timestamp(),
            },
            0,
        );
        assert!(pinned.history.is_empty());
        assert_eq!(pinned.tree_key, tree_key);
    }

    #[test]
    fn from_verified_history_bytes_rejects_non_canonical_bytes() {
        let flake = golden_flake(false);
        let pretty = serde_json::to_vec_pretty(&flake).unwrap();
        let key = FlakeHistoryKey::new(flake.generation, sha256_bytes(&pretty));
        assert_eq!(
            SnowFlake::from_verified_history_bytes(&pretty, &key),
            Err(CoreError::Validation)
        );
    }

    #[test]
    fn from_bytes_rejects_non_canonical_active_flake_bytes() {
        let flake = golden_flake(false);
        let pretty = serde_json::to_vec_pretty(&flake).unwrap();
        assert_ne!(pretty, flake.canonical_bytes().unwrap());
        assert_eq!(SnowFlake::from_bytes(&pretty), Err(CoreError::Validation));

        // Canonical bytes still parse cleanly.
        let canonical = flake.canonical_bytes().unwrap();
        assert_eq!(SnowFlake::from_bytes(&canonical).unwrap(), flake);
    }

    #[test]
    fn pinned_keys_and_objects_include_all_history() {
        let mut flake = golden_flake(false);
        flake
            .pinned_trees
            .get_mut("main")
            .unwrap()
            .history
            .push(PinnedTreeHistory {
                generation: 2,
                tree_key: TreeKey::new(digest('5'), crate::tree::TreeCompression::Zstd),
                timestamp: timestamp(),
            });
        let tree_keys = flake.all_pinned_tree_keys();
        assert_eq!(tree_keys.len(), 2);
        assert!(tree_keys.contains(&TreeKey::new(
            digest('2'),
            crate::tree::TreeCompression::None
        )));
        assert!(tree_keys.contains(&TreeKey::new(
            digest('5'),
            crate::tree::TreeCompression::Zstd
        )));

        let objects = flake.all_pinned_objects();
        assert_eq!(objects.len(), 1);
        assert!(
            objects.contains(&SnowPath::parse(&format!("sha256-{}-raw", "4".repeat(64))).unwrap())
        );
    }
}
