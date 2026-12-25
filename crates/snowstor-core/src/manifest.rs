//! The immutable `Manifest` (`Snow Object`) model and validation rules.

use std::collections::{BTreeMap, BTreeSet};

use base64::Engine as _;
use serde::{Deserialize, Serialize};

use crate::canonical::{sha256_bytes, to_canonical_json_bytes};
use crate::error::{CoreError, CoreResult};
use crate::path::{validate_relative_path, validate_snow_name, BlobKey, Sha256Hex, SnowPath};

/// Current manifest schema version for SnowStor v0.1.
pub const SCHEMA_VERSION: u32 = 1;

/// POSIX metadata associated with a manifest node.
///
/// `xattr` maps UTF-8 attribute names to base64-encoded raw values. `acl`
/// stores textual ACL entries. Optional and collection fields default cleanly
/// during deserialization while still being emitted deterministically during
/// canonical serialization.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct NodeMetadata {
    /// Numeric owner user ID.
    pub uid: u32,
    /// Numeric owner group ID.
    pub gid: u32,
    /// Unix permission mode bits.
    pub mode: u32,
    /// Modification time in nanoseconds since the Unix epoch.
    pub mtime_ns: i64,
    /// Optional access time in nanoseconds since the Unix epoch.
    pub atime_ns: Option<i64>,
    /// Extended attributes: name -> base64-encoded raw value.
    pub xattr: BTreeMap<String, String>,
    /// Textual ACL entries.
    pub acl: Vec<String>,
}

/// A single entry in a manifest's `contents` map.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum ContentEntry {
    /// A regular file backed by a content-addressed blob.
    File {
        blob: BlobKey,
        size: u64,
        metadata: NodeMetadata,
    },
    /// An empty or explicit directory node.
    Dir { metadata: NodeMetadata },
    /// A symbolic link pointing at `symlink_target`.
    Symlink {
        symlink_target: String,
        metadata: NodeMetadata,
    },
    /// A hard link pointing at a `File` entry within the same manifest.
    Hardlink {
        hardlink_target: String,
        metadata: NodeMetadata,
    },
}

impl ContentEntry {
    /// Return the POSIX metadata for this entry.
    pub fn metadata(&self) -> &NodeMetadata {
        match self {
            Self::File { metadata, .. }
            | Self::Dir { metadata }
            | Self::Symlink { metadata, .. }
            | Self::Hardlink { metadata, .. } => metadata,
        }
    }
}

/// A SnowStor `Manifest` (`Snow Object`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// Schema version; must be [`SCHEMA_VERSION`].
    pub schema_version: u32,
    /// Human-readable display name used as the `SnowPath` name segment.
    pub name: String,
    /// Relative path -> content entry.
    pub contents: BTreeMap<String, ContentEntry>,
    /// Relative path -> referenced child `SnowPath`.
    pub references: BTreeMap<String, SnowPath>,
    /// Metadata for the manifest root.
    pub metadata: NodeMetadata,
}

impl Manifest {
    /// Validate structural invariants of the manifest.
    ///
    /// Checks the schema version, non-empty display name, normalized relative
    /// paths for all contents and references, and that every hardlink target
    /// is itself a valid relative path pointing at a `File` entry.
    pub fn validate(&self) -> CoreResult<()> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(CoreError::Validation);
        }
        validate_snow_name(&self.name)?;

        for path in self.contents.keys() {
            validate_relative_path(path)?;
        }
        for path in self.references.keys() {
            validate_relative_path(path)?;
        }

        validate_path_conflicts(self)?;

        validate_xattr_map(&self.metadata.xattr)?;
        for entry in self.contents.values() {
            validate_xattr_map(&entry.metadata().xattr)?;
        }

        for (path, entry) in &self.contents {
            if let ContentEntry::Hardlink {
                hardlink_target, ..
            } = entry
            {
                validate_relative_path(hardlink_target)?;
                if hardlink_target == path {
                    return Err(CoreError::Validation);
                }
                match self.contents.get(hardlink_target) {
                    Some(ContentEntry::File { .. }) => {}
                    _ => return Err(CoreError::Validation),
                }
            }
        }

        Ok(())
    }

    /// Serialize the manifest to canonical compact UTF-8 JSON bytes.
    pub fn canonical_bytes(&self) -> CoreResult<Vec<u8>> {
        to_canonical_json_bytes(self)
    }

    /// Compute the manifest digest (`sha256(canonical_bytes)`).
    pub fn digest(&self) -> CoreResult<Sha256Hex> {
        Ok(sha256_bytes(&self.canonical_bytes()?))
    }

    /// Validate the manifest and derive its content-addressed `SnowPath`.
    pub fn snow_path(&self) -> CoreResult<SnowPath> {
        self.validate()?;
        let digest = self.digest()?;
        SnowPath::new(digest, &self.name)
    }

    /// Verify `sha256(bytes) == expected_digest`, then parse and validate.
    ///
    /// Digest verification happens strictly before parsing so corrupted bytes
    /// are always reported as [`CoreError::DigestMismatch`]. The persisted bytes
    /// must also exactly match the canonical serialization of the parsed
    /// manifest; non-canonical bytes are rejected with [`CoreError::Validation`].
    pub fn from_verified_bytes(bytes: &[u8], expected_digest: &Sha256Hex) -> CoreResult<Self> {
        let actual = sha256_bytes(bytes);
        if actual != *expected_digest {
            return Err(CoreError::DigestMismatch);
        }
        let manifest: Manifest =
            serde_json::from_slice(bytes).map_err(|_| CoreError::Serialization)?;
        manifest.validate()?;
        if manifest.canonical_bytes()? != bytes {
            return Err(CoreError::Validation);
        }
        Ok(manifest)
    }

    /// Verify `bytes` against `expected_path`'s digest and display name.
    ///
    /// In addition to [`Manifest::from_verified_bytes`], this rejects manifests
    /// whose embedded `name` does not match the `SnowPath` name suffix (which
    /// would otherwise allow a forged suffix to address the same bytes).
    pub fn from_verified_snow_path(bytes: &[u8], expected_path: &SnowPath) -> CoreResult<Self> {
        let manifest = Self::from_verified_bytes(bytes, expected_path.digest())?;
        if manifest.snow_path()? != *expected_path {
            return Err(CoreError::Validation);
        }
        Ok(manifest)
    }

    /// Collect every blob referenced by `File` entries in this manifest.
    pub fn referenced_blobs(&self) -> BTreeSet<BlobKey> {
        let mut blobs = BTreeSet::new();
        for entry in self.contents.values() {
            if let ContentEntry::File { blob, .. } = entry {
                blobs.insert(blob.clone());
            }
        }
        blobs
    }

    /// Collect every child `SnowPath` referenced by this manifest.
    pub fn referenced_objects(&self) -> BTreeSet<SnowPath> {
        self.references.values().cloned().collect()
    }
}

/// Validate cross-map `contents`/`references` path conflicts and structural
/// nesting rules.
///
/// * Exact `contents`/`references` collisions are rejected.
/// * A `references` path may live inside a `contents` `Dir` (so references can
///   be mounted under an explicit directory), but not under a `File`,
///   `Symlink`, or `Hardlink`.
/// * Nothing may live under a `references` path, and no `references` path may
///   be nested under another `references` path.
/// * No `contents` entry may live under a non-directory `contents` entry.
fn validate_path_conflicts(manifest: &Manifest) -> CoreResult<()> {
    for path in manifest.contents.keys() {
        if manifest.references.contains_key(path) {
            return Err(CoreError::Validation);
        }
    }

    for reference_path in manifest.references.keys() {
        // No reference may be nested under another reference.
        for ancestor in path_ancestors(reference_path) {
            if manifest.references.contains_key(ancestor) {
                return Err(CoreError::Validation);
            }
        }
        // A reference may only be nested under an explicit contents `Dir`.
        for ancestor in path_ancestors(reference_path) {
            if let Some(entry) = manifest.contents.get(ancestor) {
                if !matches!(entry, ContentEntry::Dir { .. }) {
                    return Err(CoreError::Validation);
                }
            }
        }
    }

    for content_path in manifest.contents.keys() {
        for ancestor in path_ancestors(content_path) {
            // Nothing may be nested under a reference.
            if manifest.references.contains_key(ancestor) {
                return Err(CoreError::Validation);
            }
            // No contents entry may be nested under a non-directory entry.
            if let Some(entry) = manifest.contents.get(ancestor) {
                if !matches!(entry, ContentEntry::Dir { .. }) {
                    return Err(CoreError::Validation);
                }
            }
        }
    }

    Ok(())
}

/// Iterate over every proper ancestor directory prefix of a normalized path.
///
/// Each `/` index directly yields the corresponding prefix slice, so iterating
/// all ancestors is O(L) instead of re-checking `starts_with` per prefix.
fn path_ancestors(path: &str) -> impl Iterator<Item = &str> {
    path.match_indices('/').filter_map(move |(index, _)| {
        (index > 0 && index + 1 < path.len()).then_some(&path[..index])
    })
}

/// Validate xattr keys and standard-base64 values.
fn validate_xattr_map(xattr: &BTreeMap<String, String>) -> CoreResult<()> {
    for (key, value) in xattr {
        if key.is_empty() || key.contains('\0') {
            return Err(CoreError::Validation);
        }
        base64::engine::general_purpose::STANDARD
            .decode(value)
            .map_err(|_| CoreError::Validation)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::path::BlobKey;

    const GOLDEN_MANIFEST: &str = concat!(
        r#"{"contents":{"dir/empty":{"kind":"dir","metadata":{"acl":[],"atime_ns":null,"gid":1000,"mode":493,"mtime_ns":1700000000000000000,"uid":1000,"xattr":{}}},"#,
        r#""dir/file.txt":{"blob":"sha256-1111111111111111111111111111111111111111111111111111111111111111","kind":"file","metadata":{"acl":[],"atime_ns":null,"gid":1000,"mode":420,"mtime_ns":1700000000000000000,"uid":1000,"xattr":{}},"size":12},"#,
        r#""dir/hardlink.txt":{"hardlink_target":"dir/file.txt","kind":"hardlink","metadata":{"acl":[],"atime_ns":null,"gid":1000,"mode":420,"mtime_ns":1700000000000000000,"uid":1000,"xattr":{}}},"#,
        r#""dir/sym":{"kind":"symlink","metadata":{"acl":[],"atime_ns":null,"gid":1000,"mode":511,"mtime_ns":1700000000000000000,"uid":1000,"xattr":{}},"symlink_target":"file.txt"}},"#,
        r#""metadata":{"acl":[],"atime_ns":null,"gid":1000,"mode":493,"mtime_ns":1700000000000000000,"uid":1000,"xattr":{}},"#,
        r#""name":"original-display-name","#,
        r#""references":{"sub/dep":"sha256-2222222222222222222222222222222222222222222222222222222222222222-dep"},"#,
        r#""schema_version":1}"#
    );
    const GOLDEN_MANIFEST_DIGEST: &str =
        "0d8d0f84d420c1c860d9c695ffc81e418361977fb8b68aef919882bf882d5f70";

    fn metadata(mode: u32) -> NodeMetadata {
        NodeMetadata {
            uid: 1000,
            gid: 1000,
            mode,
            mtime_ns: 1_700_000_000_000_000_000,
            atime_ns: None,
            xattr: BTreeMap::new(),
            acl: Vec::new(),
        }
    }

    fn golden_manifest(reverse: bool) -> Manifest {
        let mut contents = BTreeMap::new();
        let entries = vec![
            (
                "dir/empty".to_string(),
                ContentEntry::Dir {
                    metadata: metadata(0o755),
                },
            ),
            (
                "dir/file.txt".to_string(),
                ContentEntry::File {
                    blob: BlobKey::parse(&format!("sha256-{}", "1".repeat(64))).unwrap(),
                    size: 12,
                    metadata: metadata(0o644),
                },
            ),
            (
                "dir/hardlink.txt".to_string(),
                ContentEntry::Hardlink {
                    hardlink_target: "dir/file.txt".to_string(),
                    metadata: metadata(0o644),
                },
            ),
            (
                "dir/sym".to_string(),
                ContentEntry::Symlink {
                    symlink_target: "file.txt".to_string(),
                    metadata: metadata(0o777),
                },
            ),
        ];
        if reverse {
            for (path, entry) in entries.into_iter().rev() {
                contents.insert(path, entry);
            }
        } else {
            for (path, entry) in entries {
                contents.insert(path, entry);
            }
        }

        let mut references = BTreeMap::new();
        let dep = SnowPath::parse(&format!("sha256-{}-dep", "2".repeat(64))).unwrap();
        references.insert("sub/dep".to_string(), dep);

        Manifest {
            schema_version: SCHEMA_VERSION,
            name: "original-display-name".to_string(),
            contents,
            references,
            metadata: metadata(0o755),
        }
    }

    #[test]
    fn golden_canonical_bytes_and_digest() {
        let manifest = golden_manifest(false);
        assert!(manifest.validate().is_ok());

        let canonical = manifest.canonical_bytes().unwrap();
        assert_eq!(
            String::from_utf8(canonical.clone()).unwrap(),
            GOLDEN_MANIFEST
        );
        assert_eq!(manifest.digest().unwrap().as_str(), GOLDEN_MANIFEST_DIGEST);

        let reversed = golden_manifest(true);
        assert_eq!(reversed.canonical_bytes().unwrap(), canonical);
        assert_eq!(reversed.digest().unwrap().as_str(), GOLDEN_MANIFEST_DIGEST);
    }

    #[test]
    fn snow_path_derivation_uses_manifest_name() {
        let manifest = golden_manifest(false);
        let snow_path = manifest.snow_path().unwrap();
        assert_eq!(snow_path.digest().as_str(), GOLDEN_MANIFEST_DIGEST);
        assert_eq!(snow_path.encoded_name(), "original-display-name");
        assert_eq!(
            snow_path.as_str(),
            format!("sha256-{GOLDEN_MANIFEST_DIGEST}-original-display-name")
        );
    }

    #[test]
    fn referenced_blobs_and_objects() {
        let manifest = golden_manifest(false);
        let blobs: Vec<_> = manifest.referenced_blobs().into_iter().collect();
        assert_eq!(blobs.len(), 1);
        assert_eq!(blobs[0].hex(), "1".repeat(64));
        let objects: Vec<_> = manifest.referenced_objects().into_iter().collect();
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].encoded_name(), "dep");
    }

    #[test]
    fn validation_rejects_invalid_relative_paths() {
        for bad_path in ["../a", "/abs", "a//b", "a\0b", "a/", ".", "a/./b"] {
            let mut contents = golden_manifest(false);
            let entry = contents.contents.remove("dir/empty").unwrap();
            contents.contents.insert(bad_path.to_string(), entry);
            assert_eq!(contents.validate(), Err(CoreError::InvalidRelativePath));

            let mut references = golden_manifest(false);
            let dep = references.references.remove("sub/dep").unwrap();
            references.references.insert(bad_path.to_string(), dep);
            assert_eq!(references.validate(), Err(CoreError::InvalidRelativePath));
        }
    }

    #[test]
    fn validation_rejects_dangling_and_non_file_hardlinks() {
        let mut manifest = golden_manifest(false);
        manifest.contents.insert(
            "dir/badlink".to_string(),
            ContentEntry::Hardlink {
                hardlink_target: "dir/missing".to_string(),
                metadata: metadata(0o644),
            },
        );
        assert_eq!(manifest.validate(), Err(CoreError::Validation));

        let mut manifest = golden_manifest(false);
        manifest.contents.insert(
            "dir/badlink".to_string(),
            ContentEntry::Hardlink {
                hardlink_target: "dir/empty".to_string(),
                metadata: metadata(0o644),
            },
        );
        assert_eq!(manifest.validate(), Err(CoreError::Validation));

        let mut manifest = golden_manifest(false);
        manifest.contents.insert(
            "dir/self".to_string(),
            ContentEntry::Hardlink {
                hardlink_target: "dir/self".to_string(),
                metadata: metadata(0o644),
            },
        );
        assert_eq!(manifest.validate(), Err(CoreError::Validation));

        let mut manifest = golden_manifest(false);
        manifest.contents.insert(
            "dir/traversal".to_string(),
            ContentEntry::Hardlink {
                hardlink_target: "../outside".to_string(),
                metadata: metadata(0o644),
            },
        );
        assert_eq!(manifest.validate(), Err(CoreError::InvalidRelativePath));
    }

    #[test]
    fn validation_rejects_bad_schema_version_and_empty_name() {
        let mut manifest = golden_manifest(false);
        manifest.schema_version = 2;
        assert_eq!(manifest.validate(), Err(CoreError::Validation));

        let mut manifest = golden_manifest(false);
        manifest.name.clear();
        assert_eq!(manifest.validate(), Err(CoreError::InvalidSnowPath));

        let mut manifest = golden_manifest(false);
        manifest.name = "../escape".to_string();
        assert_eq!(manifest.validate(), Err(CoreError::InvalidSnowPath));
    }

    #[test]
    fn from_verified_bytes_verifies_before_parsing() {
        let manifest = golden_manifest(false);
        let bytes = manifest.canonical_bytes().unwrap();
        let digest = manifest.digest().unwrap();
        let parsed = Manifest::from_verified_bytes(&bytes, &digest).unwrap();
        assert_eq!(parsed, manifest);

        // Corrupted bytes are reported as DigestMismatch, not Serialization.
        let mut corrupted = bytes.clone();
        corrupted[0] = b'[';
        assert_eq!(
            Manifest::from_verified_bytes(&corrupted, &digest),
            Err(CoreError::DigestMismatch)
        );

        // A wrong expected digest is also a DigestMismatch.
        let other = Sha256Hex::from_hex(&"0".repeat(64)).unwrap();
        assert_eq!(
            Manifest::from_verified_bytes(&bytes, &other),
            Err(CoreError::DigestMismatch)
        );

        // Valid digest over structurally invalid manifest fails validation.
        let mut invalid = manifest.clone();
        invalid.schema_version = 99;
        let invalid_bytes = invalid.canonical_bytes().unwrap();
        let invalid_digest = sha256_bytes(&invalid_bytes);
        assert_eq!(
            Manifest::from_verified_bytes(&invalid_bytes, &invalid_digest),
            Err(CoreError::Validation)
        );
    }

    #[test]
    fn validation_enforces_xattr_keys_and_base64_values() {
        let mut manifest = golden_manifest(false);
        manifest
            .metadata
            .xattr
            .insert("user.valid".to_string(), "aGVsbG8=".to_string());
        if let Some(ContentEntry::Dir { metadata }) = manifest.contents.get_mut("dir/empty") {
            metadata
                .xattr
                .insert("user.entry".to_string(), "d29ybGQ=".to_string());
        }
        assert_eq!(manifest.validate(), Ok(()));

        let mut bad_root = manifest.clone();
        bad_root
            .metadata
            .xattr
            .insert("user.bad".to_string(), "not base64!!!".to_string());
        assert_eq!(bad_root.validate(), Err(CoreError::Validation));

        let mut bad_entry = manifest.clone();
        if let Some(ContentEntry::File { metadata, .. }) =
            bad_entry.contents.get_mut("dir/file.txt")
        {
            metadata
                .xattr
                .insert("user.bad".to_string(), "%%%".to_string());
        }
        assert_eq!(bad_entry.validate(), Err(CoreError::Validation));

        let mut empty_key = manifest.clone();
        empty_key
            .metadata
            .xattr
            .insert(String::new(), "aGVsbG8=".to_string());
        assert_eq!(empty_key.validate(), Err(CoreError::Validation));

        let mut nul_key = manifest.clone();
        nul_key
            .metadata
            .xattr
            .insert("user.a\0b".to_string(), "aGVsbG8=".to_string());
        assert_eq!(nul_key.validate(), Err(CoreError::Validation));
    }

    #[test]
    fn verified_manifest_requires_canonical_bytes_and_matching_snow_path_name() {
        let manifest = golden_manifest(false);
        let canonical = manifest.canonical_bytes().unwrap();
        let digest = manifest.digest().unwrap();
        let snow_path = manifest.snow_path().unwrap();

        // Non-canonical bytes (pretty JSON) with a matching digest are rejected.
        let pretty = serde_json::to_vec_pretty(&manifest).unwrap();
        assert_ne!(pretty, canonical);
        let pretty_digest = sha256_bytes(&pretty);
        assert_eq!(
            Manifest::from_verified_bytes(&pretty, &pretty_digest),
            Err(CoreError::Validation)
        );

        // Valid canonical bytes verify against the full snow path.
        assert_eq!(
            Manifest::from_verified_snow_path(&canonical, &snow_path).unwrap(),
            manifest
        );

        // The same digest with a forged name suffix is rejected.
        let forged = SnowPath::new(digest.clone(), "forged-display-name").unwrap();
        assert_eq!(
            Manifest::from_verified_snow_path(&canonical, &forged),
            Err(CoreError::Validation)
        );

        // Digest mismatch still takes precedence over canonical/name checks.
        let wrong_digest = Sha256Hex::from_hex(&"0".repeat(64)).unwrap();
        let wrong_path = SnowPath::new(wrong_digest, "original-display-name").unwrap();
        assert_eq!(
            Manifest::from_verified_snow_path(&canonical, &wrong_path),
            Err(CoreError::DigestMismatch)
        );
    }

    #[test]
    fn validation_rejects_cross_map_and_nested_path_conflicts() {
        // Exact contents/references collision.
        let mut exact = golden_manifest(false);
        exact.references.insert(
            "dir/empty".to_string(),
            SnowPath::parse(&format!("sha256-{}-dep", "2".repeat(64))).unwrap(),
        );
        assert_eq!(exact.validate(), Err(CoreError::Validation));

        // Reference nested under a contents File.
        let mut ref_under_file = golden_manifest(false);
        ref_under_file.references.insert(
            "dir/file.txt/child".to_string(),
            SnowPath::parse(&format!("sha256-{}-dep", "2".repeat(64))).unwrap(),
        );
        assert_eq!(ref_under_file.validate(), Err(CoreError::Validation));

        // Reference nested under a contents Symlink and Hardlink.
        let mut ref_under_symlink = golden_manifest(false);
        ref_under_symlink.references.insert(
            "dir/sym/child".to_string(),
            SnowPath::parse(&format!("sha256-{}-dep", "2".repeat(64))).unwrap(),
        );
        assert_eq!(ref_under_symlink.validate(), Err(CoreError::Validation));

        let mut ref_under_hardlink = golden_manifest(false);
        ref_under_hardlink.references.insert(
            "dir/hardlink.txt/child".to_string(),
            SnowPath::parse(&format!("sha256-{}-dep", "2".repeat(64))).unwrap(),
        );
        assert_eq!(ref_under_hardlink.validate(), Err(CoreError::Validation));

        // Contents entry nested under a references path.
        let mut contents_under_ref = golden_manifest(false);
        contents_under_ref.contents.insert(
            "sub/dep/child".to_string(),
            ContentEntry::Dir {
                metadata: metadata(0o755),
            },
        );
        assert_eq!(contents_under_ref.validate(), Err(CoreError::Validation));

        // Nested references (one reference path is an ancestor of another).
        let mut nested_refs = golden_manifest(false);
        nested_refs.references.insert(
            "sub/dep/child".to_string(),
            SnowPath::parse(&format!("sha256-{}-dep", "2".repeat(64))).unwrap(),
        );
        assert_eq!(nested_refs.validate(), Err(CoreError::Validation));

        // Contents file nested under another contents file.
        let mut contents_under_file = golden_manifest(false);
        contents_under_file.contents.insert(
            "dir/file.txt/child".to_string(),
            ContentEntry::Dir {
                metadata: metadata(0o755),
            },
        );
        assert_eq!(contents_under_file.validate(), Err(CoreError::Validation));

        // A reference mounted inside an explicit contents Dir is allowed.
        let mut ref_in_dir = golden_manifest(false);
        ref_in_dir.contents.insert(
            "sub".to_string(),
            ContentEntry::Dir {
                metadata: metadata(0o755),
            },
        );
        assert_eq!(ref_in_dir.validate(), Ok(()));
    }

    #[test]
    fn metadata_deserialization_defaults_optional_fields() {
        let json = r#"{"mode":493,"mtime_ns":1700000000000000000,"uid":1000,"gid":1000}"#;
        let metadata: NodeMetadata = serde_json::from_str(json).unwrap();
        assert_eq!(metadata.uid, 1000);
        assert_eq!(metadata.gid, 1000);
        assert_eq!(metadata.mode, 493);
        assert_eq!(metadata.mtime_ns, 1_700_000_000_000_000_000);
        assert_eq!(metadata.atime_ns, None);
        assert!(metadata.xattr.is_empty());
        assert!(metadata.acl.is_empty());
    }
}
