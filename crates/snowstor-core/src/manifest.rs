//! The immutable `Manifest` (`Snow Object`) model and validation rules.

use std::collections::{BTreeMap, BTreeSet};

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
    /// are always reported as [`CoreError::DigestMismatch`].
    pub fn from_verified_bytes(bytes: &[u8], expected_digest: &Sha256Hex) -> CoreResult<Self> {
        let actual = sha256_bytes(bytes);
        if actual != *expected_digest {
            return Err(CoreError::DigestMismatch);
        }
        let manifest: Manifest =
            serde_json::from_slice(bytes).map_err(|_| CoreError::Serialization)?;
        manifest.validate()?;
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
