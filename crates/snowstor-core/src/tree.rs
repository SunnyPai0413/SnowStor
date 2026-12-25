//! Immutable `FsTree` snapshots serialized as flat sorted JSONL.

use std::collections::BTreeMap;
use std::fmt;
use std::io::{Cursor, Read};
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::canonical::{sha256_bytes, to_canonical_json_bytes};
use crate::error::{CoreError, CoreResult};
use crate::manifest::SCHEMA_VERSION;
use crate::path::{validate_virtual_path, SnowPath, TreeKey};

/// Fixed zstd compression level used for deterministic tree snapshots.
pub const ZSTD_COMPRESSION_LEVEL: i32 = 3;

/// Maximum decompressed size of an `FsTree` snapshot (128 MiB).
pub const MAX_TREE_DECOMPRESSED_BYTES: usize = 128 * 1024 * 1024;

/// Decompress a zstd payload while refusing to produce more than `limit` bytes.
fn decode_zstd_bounded(bytes: &[u8], limit: usize) -> CoreResult<Vec<u8>> {
    let decoder =
        zstd::stream::read::Decoder::new(Cursor::new(bytes)).map_err(|_| CoreError::Compression)?;
    let mut limited = decoder.take((limit as u64).saturating_add(1));
    let mut decompressed = Vec::new();
    limited
        .read_to_end(&mut decompressed)
        .map_err(|_| CoreError::Compression)?;
    if decompressed.len() > limit {
        return Err(CoreError::Validation);
    }
    Ok(decompressed)
}

/// Compression mode applied to a persisted `FsTree` snapshot.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum TreeCompression {
    /// Uncompressed JSONL.
    #[default]
    None,
    /// Deterministic zstd compression at level 3.
    Zstd,
}

impl fmt::Display for TreeCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("none"),
            Self::Zstd => f.write_str("zstd"),
        }
    }
}

impl FromStr for TreeCompression {
    type Err = CoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "none" => Ok(Self::None),
            "zstd" => Ok(Self::Zstd),
            _ => Err(CoreError::Validation),
        }
    }
}

/// First-line header of an `FsTree` JSONL snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsTreeHeader {
    /// Schema version; must be [`SCHEMA_VERSION`].
    pub schema_version: u32,
    /// Explicit immutable tree identifier.
    pub id: String,
    /// Human-readable tree name.
    pub name: String,
    /// Optional parent tree identifier.
    pub parent_id: Option<String>,
    /// Snapshot creation timestamp.
    pub timestamp: DateTime<Utc>,
    /// Compression mode used for the persisted object.
    pub compression: TreeCompression,
}

/// An immutable flat directory-tree snapshot.
///
/// Entries map absolute POSIX virtual paths to `SnowPath`s. The `BTreeMap`
/// guarantees strictly ascending lexicographical virtual-path order and
/// uniqueness on serialization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FsTree {
    /// Snapshot header metadata.
    pub header: FsTreeHeader,
    /// Virtual path -> snow path mapping.
    pub entries: BTreeMap<String, SnowPath>,
}

/// A single changed virtual path in a [`TreeDiff`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeDiffEntry {
    /// The affected virtual path.
    pub virtual_path: String,
    /// Snow path in the source tree, if present.
    pub from: Option<SnowPath>,
    /// Snow path in the target tree, if present.
    pub to: Option<SnowPath>,
}

/// Deterministic diff between two [`FsTree`] snapshots.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TreeDiff {
    /// Paths present only in the target tree.
    pub added: Vec<TreeDiffEntry>,
    /// Paths present only in the source tree.
    pub removed: Vec<TreeDiffEntry>,
    /// Paths present in both trees with different snow paths.
    pub modified: Vec<TreeDiffEntry>,
}

impl FsTree {
    /// Serialize the tree to flat JSONL bytes.
    ///
    /// Line 1 is the canonical JSON header. Lines 2..N are compact
    /// `["<virtual_path>","<snow_path>"]` lines sorted by virtual path. Every
    /// line, including the last, is terminated by `\n`.
    pub fn serialize_jsonl(&self) -> CoreResult<Vec<u8>> {
        if self.header.schema_version != SCHEMA_VERSION {
            return Err(CoreError::Validation);
        }

        let mut output = to_canonical_json_bytes(&self.header)?;
        output.push(b'\n');
        for (virtual_path, snow_path) in &self.entries {
            validate_virtual_path(virtual_path)?;
            let line = serde_json::to_string(&(virtual_path, snow_path))
                .map_err(|_| CoreError::Serialization)?;
            output.extend_from_slice(line.as_bytes());
            output.push(b'\n');
        }
        Ok(output)
    }

    /// Serialize and optionally compress the tree, returning the persisted
    /// bytes and their content-addressed [`TreeKey`].
    pub fn serialize_persisted(&self) -> CoreResult<(Vec<u8>, TreeKey)> {
        let jsonl = self.serialize_jsonl()?;
        let compression = self.header.compression;
        let persisted = match compression {
            TreeCompression::None => jsonl,
            TreeCompression::Zstd => zstd::bulk::compress(&jsonl, ZSTD_COMPRESSION_LEVEL)
                .map_err(|_| CoreError::Compression)?,
        };
        let digest = sha256_bytes(&persisted);
        let key = TreeKey::new(digest, compression);
        Ok((persisted, key))
    }

    /// Verify persisted bytes against `expected_key`, decompress if needed,
    /// and parse/validate the JSONL snapshot.
    pub fn from_verified_bytes(bytes: &[u8], expected_key: &TreeKey) -> CoreResult<Self> {
        let actual = sha256_bytes(bytes);
        if actual != *expected_key.digest() {
            return Err(CoreError::DigestMismatch);
        }

        let decompressed = match expected_key.compression() {
            TreeCompression::None => bytes.to_vec(),
            TreeCompression::Zstd => decode_zstd_bounded(bytes, MAX_TREE_DECOMPRESSED_BYTES)?,
        };

        let text = std::str::from_utf8(&decompressed).map_err(|_| CoreError::Serialization)?;
        let text = text.strip_suffix('\n').unwrap_or(text);
        if text.is_empty() {
            return Err(CoreError::Serialization);
        }

        let mut lines = text.split('\n');
        let header_line = lines.next().ok_or(CoreError::Serialization)?;
        if header_line.is_empty() {
            return Err(CoreError::Serialization);
        }
        let header: FsTreeHeader =
            serde_json::from_str(header_line).map_err(|_| CoreError::Serialization)?;
        if header.schema_version != SCHEMA_VERSION {
            return Err(CoreError::Validation);
        }
        if header.compression != expected_key.compression() {
            return Err(CoreError::Validation);
        }

        let mut entries = BTreeMap::new();
        let mut previous: Option<String> = None;
        for line in lines {
            if line.is_empty() {
                return Err(CoreError::Serialization);
            }
            let (virtual_path, snow_path_str): (String, String) =
                serde_json::from_str(line).map_err(|_| CoreError::Serialization)?;
            validate_virtual_path(&virtual_path)?;
            let snow_path = SnowPath::parse(&snow_path_str)?;
            if let Some(prev) = &previous {
                if virtual_path.as_str() <= prev.as_str() {
                    return Err(CoreError::Validation);
                }
            }
            previous = Some(virtual_path.clone());
            entries.insert(virtual_path, snow_path);
        }

        let tree = Self { header, entries };
        if tree.serialize_jsonl()? != decompressed {
            return Err(CoreError::Validation);
        }
        Ok(tree)
    }

    /// Compute the deterministic diff from `self` to `other`.
    pub fn diff(&self, other: &FsTree) -> TreeDiff {
        let mut diff = TreeDiff::default();

        for (virtual_path, snow_path) in &self.entries {
            match other.entries.get(virtual_path) {
                None => diff.removed.push(TreeDiffEntry {
                    virtual_path: virtual_path.clone(),
                    from: Some(snow_path.clone()),
                    to: None,
                }),
                Some(other_snow) if other_snow != snow_path => diff.modified.push(TreeDiffEntry {
                    virtual_path: virtual_path.clone(),
                    from: Some(snow_path.clone()),
                    to: Some(other_snow.clone()),
                }),
                Some(_) => {}
            }
        }

        for (virtual_path, snow_path) in &other.entries {
            if !self.entries.contains_key(virtual_path) {
                diff.added.push(TreeDiffEntry {
                    virtual_path: virtual_path.clone(),
                    from: None,
                    to: Some(snow_path.clone()),
                });
            }
        }

        diff
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::path::Sha256Hex;
    use chrono::TimeZone;
    use std::collections::BTreeSet;

    fn timestamp() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 12, 24, 0, 0, 0).unwrap()
    }

    fn snow(hex_char: char, name: &str) -> SnowPath {
        let digest = Sha256Hex::from_hex(&hex_char.to_string().repeat(64)).unwrap();
        SnowPath::new(digest, name).unwrap()
    }

    fn header(compression: TreeCompression) -> FsTreeHeader {
        FsTreeHeader {
            schema_version: SCHEMA_VERSION,
            id: "tree-1".to_string(),
            name: "main".to_string(),
            parent_id: None,
            timestamp: timestamp(),
            compression,
        }
    }

    fn sample_tree(compression: TreeCompression) -> FsTree {
        let mut entries = BTreeMap::new();
        entries.insert("/photos/2026/trip".to_string(), snow('2', "trip"));
        entries.insert("/docs/a.txt".to_string(), snow('1', "a.txt"));
        FsTree {
            header: header(compression),
            entries,
        }
    }

    #[test]
    fn jsonl_header_is_canonical_and_entries_are_sorted() {
        let tree = sample_tree(TreeCompression::None);
        let jsonl = tree.serialize_jsonl().unwrap();
        let text = std::str::from_utf8(&jsonl).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines[0],
            r#"{"compression":"none","id":"tree-1","name":"main","parent_id":null,"schema_version":1,"timestamp":"2026-12-24T00:00:00Z"}"#
        );
        assert_eq!(
            lines[1],
            format!(r#"["/docs/a.txt","sha256-{}-a.txt"]"#, "1".repeat(64))
        );
        assert_eq!(
            lines[2],
            format!(r#"["/photos/2026/trip","sha256-{}-trip"]"#, "2".repeat(64))
        );
        assert!(text.ends_with('\n'));
    }

    #[test]
    fn deterministic_roundtrip_none_and_zstd() {
        for compression in [TreeCompression::None, TreeCompression::Zstd] {
            let tree = sample_tree(compression);
            let (bytes_a, key_a) = tree.serialize_persisted().unwrap();
            let (bytes_b, key_b) = tree.serialize_persisted().unwrap();
            assert_eq!(bytes_a, bytes_b, "serialization must be deterministic");
            assert_eq!(key_a, key_b);
            assert_eq!(key_a.compression(), compression);
            assert_eq!(key_a.digest(), &sha256_bytes(&bytes_a));

            if compression == TreeCompression::Zstd {
                assert!(zstd::stream::decode_all(Cursor::new(&bytes_a)).is_ok());
            }

            let parsed = FsTree::from_verified_bytes(&bytes_a, &key_a).unwrap();
            assert_eq!(parsed, tree);
        }
    }

    #[test]
    fn from_verified_bytes_rejects_digest_mismatch_and_corruption() {
        let tree = sample_tree(TreeCompression::Zstd);
        let (bytes, key) = tree.serialize_persisted().unwrap();

        let mut corrupted = bytes.clone();
        corrupted[0] ^= 0xFF;
        assert_eq!(
            FsTree::from_verified_bytes(&corrupted, &key),
            Err(CoreError::DigestMismatch)
        );

        let wrong_key = TreeKey::new(
            Sha256Hex::from_hex(&"0".repeat(64)).unwrap(),
            TreeCompression::Zstd,
        );
        assert_eq!(
            FsTree::from_verified_bytes(&bytes, &wrong_key),
            Err(CoreError::DigestMismatch)
        );

        // Bytes that hash to the key but are not valid zstd must fail decompression.
        let garbage = b"not zstd at all".to_vec();
        let garbage_key = TreeKey::new(sha256_bytes(&garbage), TreeCompression::Zstd);
        assert_eq!(
            FsTree::from_verified_bytes(&garbage, &garbage_key),
            Err(CoreError::Compression)
        );

        // Compression mode mismatch between key and header is rejected.
        let (plain_bytes, _) = sample_tree(TreeCompression::None)
            .serialize_persisted()
            .unwrap();
        let plain_key = TreeKey::new(sha256_bytes(&plain_bytes), TreeCompression::Zstd);
        assert!(FsTree::from_verified_bytes(&plain_bytes, &plain_key).is_err());
    }

    #[test]
    fn bounded_zstd_decode_rejects_decompression_bomb() {
        let limit = 1024;
        let payload = vec![b'a'; limit + 1];
        let compressed = zstd::bulk::compress(&payload, ZSTD_COMPRESSION_LEVEL).unwrap();
        assert_eq!(
            decode_zstd_bounded(&compressed, limit),
            Err(CoreError::Validation)
        );

        let at_limit = vec![b'a'; limit];
        let compressed_at_limit = zstd::bulk::compress(&at_limit, ZSTD_COMPRESSION_LEVEL).unwrap();
        assert_eq!(
            decode_zstd_bounded(&compressed_at_limit, limit).unwrap(),
            at_limit
        );
    }

    #[test]
    fn rejects_duplicate_and_unsorted_entries() {
        let header_json = r#"{"compression":"none","id":"t","name":"n","parent_id":null,"schema_version":1,"timestamp":"2026-12-24T00:00:00Z"}"#;
        let a = format!("sha256-{}-a", "1".repeat(64));
        let b = format!("sha256-{}-b", "2".repeat(64));

        let unsorted = format!("{header_json}\n[\"/b\",\"{b}\"]\n[\"/a\",\"{a}\"]\n");
        let bytes = unsorted.into_bytes();
        let key = TreeKey::new(sha256_bytes(&bytes), TreeCompression::None);
        assert_eq!(
            FsTree::from_verified_bytes(&bytes, &key),
            Err(CoreError::Validation)
        );

        let duplicate = format!("{header_json}\n[\"/a\",\"{a}\"]\n[\"/a\",\"{b}\"]\n");
        let bytes = duplicate.into_bytes();
        let key = TreeKey::new(sha256_bytes(&bytes), TreeCompression::None);
        assert_eq!(
            FsTree::from_verified_bytes(&bytes, &key),
            Err(CoreError::Validation)
        );

        let invalid_path = format!("{header_json}\n[\"relative\",\"{a}\"]\n");
        let bytes = invalid_path.into_bytes();
        let key = TreeKey::new(sha256_bytes(&bytes), TreeCompression::None);
        assert_eq!(
            FsTree::from_verified_bytes(&bytes, &key),
            Err(CoreError::InvalidVirtualPath)
        );

        let invalid_snow = format!("{header_json}\n[\"/a\",\"not-a-snow-path\"]\n");
        let bytes = invalid_snow.into_bytes();
        let key = TreeKey::new(sha256_bytes(&bytes), TreeCompression::None);
        assert_eq!(
            FsTree::from_verified_bytes(&bytes, &key),
            Err(CoreError::InvalidSnowPath)
        );
    }

    #[test]
    fn from_verified_bytes_rejects_non_canonical_jsonl() {
        let tree = sample_tree(TreeCompression::None);
        let (bytes, _key) = tree.serialize_persisted().unwrap();
        let text = String::from_utf8(bytes).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        let non_canonical = format!(
            "{}\n{}\n{}\n",
            lines[0],
            lines[1].replacen(',', ", ", 1),
            lines[2]
        );
        let bytes = non_canonical.into_bytes();
        let key = TreeKey::new(sha256_bytes(&bytes), TreeCompression::None);
        assert_eq!(
            FsTree::from_verified_bytes(&bytes, &key),
            Err(CoreError::Validation)
        );
    }

    #[test]
    fn empty_tree_roundtrip() {
        let tree = FsTree {
            header: header(TreeCompression::None),
            entries: BTreeMap::new(),
        };
        let (bytes, key) = tree.serialize_persisted().unwrap();
        let parsed = FsTree::from_verified_bytes(&bytes, &key).unwrap();
        assert_eq!(parsed, tree);
        assert!(parsed.entries.is_empty());
    }

    #[test]
    fn diff_computes_added_removed_modified() {
        let mut a_entries = BTreeMap::new();
        a_entries.insert("/keep".to_string(), snow('1', "keep"));
        a_entries.insert("/remove".to_string(), snow('2', "remove"));
        a_entries.insert("/modify".to_string(), snow('3', "old"));
        let tree_a = FsTree {
            header: header(TreeCompression::None),
            entries: a_entries,
        };

        let mut b_entries = BTreeMap::new();
        b_entries.insert("/keep".to_string(), snow('1', "keep"));
        b_entries.insert("/modify".to_string(), snow('4', "new"));
        b_entries.insert("/add".to_string(), snow('5', "add"));
        let tree_b = FsTree {
            header: header(TreeCompression::None),
            entries: b_entries,
        };

        let diff = tree_a.diff(&tree_b);
        assert_eq!(diff.added.len(), 1);
        assert_eq!(diff.added[0].virtual_path, "/add");
        assert_eq!(diff.added[0].from, None);
        assert_eq!(diff.added[0].to.as_ref().unwrap().encoded_name(), "add");

        assert_eq!(diff.removed.len(), 1);
        assert_eq!(diff.removed[0].virtual_path, "/remove");
        assert_eq!(diff.removed[0].to, None);

        assert_eq!(diff.modified.len(), 1);
        assert_eq!(diff.modified[0].virtual_path, "/modify");
        assert_eq!(
            diff.modified[0].from.as_ref().unwrap().encoded_name(),
            "old"
        );
        assert_eq!(diff.modified[0].to.as_ref().unwrap().encoded_name(), "new");

        let reverse = tree_b.diff(&tree_a);
        assert_eq!(reverse.added.len(), 1);
        assert_eq!(reverse.added[0].virtual_path, "/remove");
        assert_eq!(reverse.removed.len(), 1);
        assert_eq!(reverse.removed[0].virtual_path, "/add");

        // Diff is deterministic and path sets are unique.
        let paths: BTreeSet<_> = diff
            .added
            .iter()
            .chain(diff.removed.iter())
            .chain(diff.modified.iter())
            .map(|entry| entry.virtual_path.clone())
            .collect();
        assert_eq!(paths.len(), 3);
    }
}
