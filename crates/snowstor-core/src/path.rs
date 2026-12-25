//! Content-addressed keys and POSIX path validators.
//!
//! This module implements the key formats defined in `docs/SPEC-v0.1.md` §2:
//!
//! * [`Sha256Hex`] — validated 64-character lowercase hex digest.
//! * [`BlobKey`] — `sha256-<hex>` and its `blobs/` S3 key.
//! * [`SnowPath`] — `sha256-<hex>-<encoded_name>` and its manifest S3 key.
//! * [`TreeKey`] — `meta/trees/sha256-<hex>.jsonl[.zst]`.
//! * [`FlakeHistoryKey`] — `meta/flake-history/v<generation:020>-sha256-<hex>.flake.json`.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::error::{CoreError, CoreResult};
use crate::tree::TreeCompression;

/// A validated 64-character lowercase hexadecimal SHA-256 digest.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Sha256Hex(String);

impl Sha256Hex {
    /// Compute the SHA-256 digest of `bytes`.
    pub fn from_bytes(bytes: &[u8]) -> Self {
        let digest = Sha256::digest(bytes);
        Self(hex::encode(digest))
    }

    /// Validate and construct a digest from a 64-character lowercase hex string.
    pub fn from_hex(value: &str) -> CoreResult<Self> {
        if value.len() != 64 {
            return Err(CoreError::InvalidDigest);
        }
        if !value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(CoreError::InvalidDigest);
        }
        Ok(Self(value.to_string()))
    }

    /// Return the digest as a lowercase hex string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Sha256Hex {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for Sha256Hex {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_hex(s)
    }
}

impl Serialize for Sha256Hex {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for Sha256Hex {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Sha256Hex::from_hex(&value).map_err(serde::de::Error::custom)
    }
}

/// A content-addressed blob key of the form `sha256-<64-lower-hex>`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlobKey {
    value: String,
    hex: Sha256Hex,
}

impl BlobKey {
    /// Compute the blob key for raw `bytes`.
    pub fn from_bytes(bytes: &[u8]) -> Self {
        Self::from_digest(Sha256Hex::from_bytes(bytes))
    }

    fn from_digest(hex: Sha256Hex) -> Self {
        let value = format!("sha256-{}", hex.as_str());
        Self { value, hex }
    }

    /// Parse a `sha256-<hex>` blob key.
    pub fn parse(value: &str) -> CoreResult<Self> {
        let hex_part = value
            .strip_prefix("sha256-")
            .ok_or(CoreError::InvalidDigest)?;
        let hex = Sha256Hex::from_hex(hex_part).map_err(|_| CoreError::InvalidDigest)?;
        Ok(Self::from_digest(hex))
    }

    /// Return the full key string `sha256-<hex>`.
    pub fn as_str(&self) -> &str {
        &self.value
    }

    /// Return the 64-character hex digest segment.
    pub fn hex(&self) -> &str {
        self.hex.as_str()
    }

    /// Return the validated digest.
    pub fn digest(&self) -> &Sha256Hex {
        &self.hex
    }

    /// Return the S3 object key `blobs/sha256-<hex>`.
    pub fn s3_key(&self) -> String {
        format!("blobs/{}", self.value)
    }

    /// Parse an S3 object key of the form `blobs/sha256-<hex>`.
    pub fn from_s3_key(value: &str) -> CoreResult<Self> {
        let key_part = value
            .strip_prefix("blobs/")
            .ok_or(CoreError::InvalidDigest)?;
        Self::parse(key_part)
    }
}

impl fmt::Display for BlobKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.value)
    }
}

impl FromStr for BlobKey {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Serialize for BlobKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.value)
    }
}

impl<'de> Deserialize<'de> for BlobKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        BlobKey::parse(&value).map_err(serde::de::Error::custom)
    }
}

/// A content-addressed snow object path: `sha256-<hex>-<encoded_name>`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SnowPath {
    value: String,
    digest: Sha256Hex,
    encoded_name: String,
}

impl SnowPath {
    /// Construct a snow path from a manifest digest and a raw display name.
    ///
    /// The raw name is percent-encoded per RFC 3986 unreserved rules. Empty
    /// names, names containing NUL, and names containing `..` are rejected.
    pub fn new(digest: Sha256Hex, raw_name: &str) -> CoreResult<Self> {
        validate_snow_name(raw_name)?;
        let encoded_name = percent_encode_name(raw_name);
        let value = format!("sha256-{}-{}", digest.as_str(), encoded_name);
        Ok(Self {
            value,
            digest,
            encoded_name,
        })
    }

    /// Parse and validate a snow path string.
    pub fn parse(value: &str) -> CoreResult<Self> {
        let rest = value
            .strip_prefix("sha256-")
            .ok_or(CoreError::InvalidSnowPath)?;
        if rest.len() < 66 {
            return Err(CoreError::InvalidSnowPath);
        }
        let hex_part = rest.get(..64).ok_or(CoreError::InvalidSnowPath)?;
        let digest = Sha256Hex::from_hex(hex_part).map_err(|_| CoreError::InvalidSnowPath)?;
        let bytes = rest.as_bytes();
        if bytes[64] != b'-' {
            return Err(CoreError::InvalidSnowPath);
        }
        let encoded_name = rest.get(65..).ok_or(CoreError::InvalidSnowPath)?;
        if encoded_name.is_empty() {
            return Err(CoreError::InvalidSnowPath);
        }
        if value.contains('/') || value.contains(':') || value.contains('\0') {
            return Err(CoreError::InvalidSnowPath);
        }

        let decoded = percent_decode_name(encoded_name)?;
        validate_snow_name(&decoded)?;
        if percent_encode_name(&decoded) != encoded_name {
            return Err(CoreError::InvalidSnowPath);
        }

        Ok(Self {
            value: value.to_string(),
            digest,
            encoded_name: encoded_name.to_string(),
        })
    }

    /// Return the manifest digest segment.
    pub fn digest(&self) -> &Sha256Hex {
        &self.digest
    }

    /// Return the percent-encoded name segment.
    pub fn encoded_name(&self) -> &str {
        &self.encoded_name
    }

    /// Return the percent-decoded raw name.
    pub fn decoded_name(&self) -> CoreResult<String> {
        percent_decode_name(&self.encoded_name)
    }

    /// Return the full snow path string.
    pub fn as_str(&self) -> &str {
        &self.value
    }

    /// Return the S3 key `meta/objects/<snow_path>.manifest.json`.
    pub fn s3_key(&self) -> String {
        format!("meta/objects/{}.manifest.json", self.value)
    }

    /// Parse an S3 key of the form `meta/objects/<snow_path>.manifest.json`.
    pub fn from_s3_key(value: &str) -> CoreResult<Self> {
        let path_part = value
            .strip_prefix("meta/objects/")
            .and_then(|rest| rest.strip_suffix(".manifest.json"))
            .ok_or(CoreError::InvalidSnowPath)?;
        Self::parse(path_part)
    }
}

impl fmt::Display for SnowPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.value)
    }
}

impl FromStr for SnowPath {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Serialize for SnowPath {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.value)
    }
}

impl<'de> Deserialize<'de> for SnowPath {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        SnowPath::parse(&value).map_err(serde::de::Error::custom)
    }
}

/// Validate a raw manifest display name used to build a [`SnowPath`].
pub(crate) fn validate_snow_name(raw_name: &str) -> CoreResult<()> {
    if raw_name.is_empty() || raw_name.contains('\0') || raw_name.contains("..") {
        return Err(CoreError::InvalidSnowPath);
    }
    Ok(())
}

fn percent_encode_name(name: &str) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(name.len());
    for &byte in name.as_bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            // Writing into a String cannot fail.
            let _ = write!(out, "%{byte:02X}");
        }
    }
    out
}

fn percent_decode_name(encoded: &str) -> CoreResult<String> {
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let byte = bytes[index];
        match byte {
            b'%' => {
                if index + 2 >= bytes.len() {
                    return Err(CoreError::InvalidSnowPath);
                }
                let high = hex_nibble(bytes[index + 1]).ok_or(CoreError::InvalidSnowPath)?;
                let low = hex_nibble(bytes[index + 2]).ok_or(CoreError::InvalidSnowPath)?;
                out.push((high << 4) | low);
                index += 3;
            }
            b'/' | b':' | b'\0' => return Err(CoreError::InvalidSnowPath),
            other => {
                out.push(other);
                index += 1;
            }
        }
    }
    String::from_utf8(out).map_err(|_| CoreError::InvalidSnowPath)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// An S3 key for a persisted `FsTree` snapshot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TreeKey {
    value: String,
    digest: Sha256Hex,
    compression: TreeCompression,
}

impl TreeKey {
    /// Construct a tree key from a persisted-bytes digest and compression mode.
    pub fn new(digest: Sha256Hex, compression: TreeCompression) -> Self {
        let suffix = match compression {
            TreeCompression::None => "jsonl",
            TreeCompression::Zstd => "jsonl.zst",
        };
        let value = format!("meta/trees/sha256-{}.{}", digest.as_str(), suffix);
        Self {
            value,
            digest,
            compression,
        }
    }

    /// Parse a tree key of the form `meta/trees/sha256-<hex>.jsonl[.zst]`.
    pub fn parse(value: &str) -> CoreResult<Self> {
        let rest = value
            .strip_prefix("meta/trees/")
            .ok_or(CoreError::InvalidSnowPath)?;
        let (digest_part, compression) = if let Some(stripped) = rest.strip_suffix(".jsonl.zst") {
            (stripped, TreeCompression::Zstd)
        } else if let Some(stripped) = rest.strip_suffix(".jsonl") {
            (stripped, TreeCompression::None)
        } else {
            return Err(CoreError::InvalidSnowPath);
        };
        let hex_part = digest_part
            .strip_prefix("sha256-")
            .ok_or(CoreError::InvalidSnowPath)?;
        let digest = Sha256Hex::from_hex(hex_part).map_err(|_| CoreError::InvalidSnowPath)?;
        Ok(Self {
            value: value.to_string(),
            digest,
            compression,
        })
    }

    /// Return the digest of the exact persisted S3 object bytes.
    pub fn digest(&self) -> &Sha256Hex {
        &self.digest
    }

    /// Return the compression mode encoded by this key.
    pub fn compression(&self) -> TreeCompression {
        self.compression
    }

    /// Return the tree key string.
    pub fn as_str(&self) -> &str {
        &self.value
    }

    /// Return the S3 key (identical to the tree key string).
    pub fn s3_key(&self) -> String {
        self.value.clone()
    }
}

impl fmt::Display for TreeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.value)
    }
}

impl FromStr for TreeKey {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Serialize for TreeKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.value)
    }
}

impl<'de> Deserialize<'de> for TreeKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        TreeKey::parse(&value).map_err(serde::de::Error::custom)
    }
}

/// An immutable versioned `SnowFlake` history S3 key.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FlakeHistoryKey {
    value: String,
    generation: u64,
    digest: Sha256Hex,
}

impl FlakeHistoryKey {
    /// Construct a history key for `generation` and the canonical flake digest.
    pub fn new(generation: u64, digest: Sha256Hex) -> Self {
        let value = format!(
            "meta/flake-history/v{generation:020}-sha256-{}.flake.json",
            digest.as_str()
        );
        Self {
            value,
            generation,
            digest,
        }
    }

    /// Parse a history key of the form
    /// `meta/flake-history/v<generation:020>-sha256-<hex>.flake.json`.
    pub fn parse(value: &str) -> CoreResult<Self> {
        let rest = value
            .strip_prefix("meta/flake-history/v")
            .and_then(|rest| rest.strip_suffix(".flake.json"))
            .ok_or(CoreError::InvalidSnowPath)?;
        if !rest.is_ascii() || rest.len() != 20 + 1 + 7 + 64 {
            return Err(CoreError::InvalidSnowPath);
        }
        let bytes = rest.as_bytes();
        if bytes[20] != b'-' {
            return Err(CoreError::InvalidSnowPath);
        }
        let generation_part = rest.get(..20).ok_or(CoreError::InvalidSnowPath)?;
        if !generation_part.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(CoreError::InvalidSnowPath);
        }
        let generation = generation_part
            .parse::<u64>()
            .map_err(|_| CoreError::InvalidSnowPath)?;
        if format!("{generation:020}") != generation_part {
            return Err(CoreError::InvalidSnowPath);
        }
        let digest_part = rest.get(21..).ok_or(CoreError::InvalidSnowPath)?;
        let hex_part = digest_part
            .strip_prefix("sha256-")
            .ok_or(CoreError::InvalidSnowPath)?;
        let digest = Sha256Hex::from_hex(hex_part).map_err(|_| CoreError::InvalidSnowPath)?;
        Ok(Self {
            value: value.to_string(),
            generation,
            digest,
        })
    }

    /// Return the generation number encoded in this key.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Return the canonical flake digest encoded in this key.
    pub fn digest(&self) -> &Sha256Hex {
        &self.digest
    }

    /// Return the history key string.
    pub fn as_str(&self) -> &str {
        &self.value
    }

    /// Return the S3 key (identical to the history key string).
    pub fn s3_key(&self) -> String {
        self.value.clone()
    }
}

impl fmt::Display for FlakeHistoryKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.value)
    }
}

impl FromStr for FlakeHistoryKey {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Serialize for FlakeHistoryKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.value)
    }
}

impl<'de> Deserialize<'de> for FlakeHistoryKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        FlakeHistoryKey::parse(&value).map_err(serde::de::Error::custom)
    }
}

/// Validate a normalized POSIX relative path.
///
/// Rejects empty paths, leading or trailing `/`, empty segments (`//`), `.`
/// and `..` segments, and NUL bytes.
pub fn validate_relative_path(path: &str) -> CoreResult<()> {
    if path.is_empty() || path.contains('\0') {
        return Err(CoreError::InvalidRelativePath);
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(CoreError::InvalidRelativePath);
    }
    for segment in path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(CoreError::InvalidRelativePath);
        }
    }
    Ok(())
}

/// Validate a POSIX virtual path.
///
/// A virtual path must start with `/`, must not contain empty segments, `.`,
/// `..`, or NUL bytes, and must not end with `/` unless it is the root path
/// `"/"`.
pub fn validate_virtual_path(path: &str) -> CoreResult<()> {
    if !path.starts_with('/') || path.contains('\0') {
        return Err(CoreError::InvalidVirtualPath);
    }
    if path == "/" {
        return Ok(());
    }
    if path.ends_with('/') {
        return Err(CoreError::InvalidVirtualPath);
    }
    for segment in path[1..].split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(CoreError::InvalidVirtualPath);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest() -> Sha256Hex {
        Sha256Hex::from_hex("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
            .unwrap()
    }

    #[test]
    fn sha256_hex_validation() {
        let valid = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        assert_eq!(Sha256Hex::from_hex(valid).unwrap().as_str(), valid);
        assert_eq!(
            Sha256Hex::from_bytes(b"hello").as_str(),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        // Uppercase, too short, too long, non-hex.
        assert!(Sha256Hex::from_hex(&valid.to_uppercase()).is_err());
        assert!(Sha256Hex::from_hex(&valid[..63]).is_err());
        assert!(Sha256Hex::from_hex(&format!("{valid}0")).is_err());
        assert!(Sha256Hex::from_hex(&"g".repeat(64)).is_err());
    }

    #[test]
    fn blob_key_roundtrip_and_s3_key() {
        let key = BlobKey::from_bytes(b"hello");
        assert_eq!(
            key.as_str(),
            "sha256-2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert_eq!(
            key.hex(),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert_eq!(
            key.s3_key(),
            "blobs/sha256-2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert_eq!(BlobKey::parse(key.as_str()).unwrap(), key);
        assert_eq!(BlobKey::from_s3_key(&key.s3_key()).unwrap(), key);
        assert!(BlobKey::parse("sha256-abc").is_err());
        assert!(BlobKey::parse(
            "md5-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        )
        .is_err());
        assert!(BlobKey::from_s3_key("meta/objects/foo").is_err());
    }

    #[test]
    fn snow_path_encodes_and_decodes_special_characters() {
        let path = SnowPath::new(digest(), "a/b:c d-._~é").unwrap();
        assert_eq!(path.encoded_name(), "a%2Fb%3Ac%20d-._~%C3%A9");
        assert_eq!(path.decoded_name().unwrap(), "a/b:c d-._~é");
        assert_eq!(path.digest(), &digest());
        assert!(!path.as_str().contains('/'));
        assert!(!path.as_str().contains(':'));
        assert_eq!(
            path.s3_key(),
            format!("meta/objects/{}.manifest.json", path.as_str())
        );
        assert_eq!(SnowPath::parse(path.as_str()).unwrap(), path);
        assert_eq!(SnowPath::from_s3_key(&path.s3_key()).unwrap(), path);
        assert_eq!(
            path.as_str(),
            format!("sha256-{}-a%2Fb%3Ac%20d-._~%C3%A9", digest())
        );
    }

    #[test]
    fn snow_path_rejects_empty_malformed_and_traversal_names() {
        assert!(SnowPath::new(digest(), "").is_err());
        assert!(SnowPath::new(digest(), "..").is_err());
        assert!(SnowPath::new(digest(), "../evil").is_err());
        assert!(SnowPath::new(digest(), "a..b").is_err());
        assert!(SnowPath::new(digest(), "a\0b").is_err());

        // Malformed encoded paths.
        assert!(SnowPath::parse("sha256-0123-short").is_err());
        assert!(SnowPath::parse(&format!("sha256-{}-", digest())).is_err());
        assert!(SnowPath::parse(&format!("sha256-{}-a/b", digest())).is_err());
        assert!(SnowPath::parse(&format!("sha256-{}-a:b", digest())).is_err());
        assert!(SnowPath::parse(&format!("sha256-{}-a..b", digest())).is_err());
        assert!(SnowPath::parse(&format!("sha256-{}-%2e%2e", digest())).is_err());
        assert!(SnowPath::parse(&format!("sha256-{}-%2", digest())).is_err());
        // Non-canonical percent encoding (lowercase hex / encoded unreserved).
        assert!(SnowPath::parse(&format!("sha256-{}-%2f", digest())).is_err());
        assert!(SnowPath::parse(&format!("sha256-{}-%41", digest())).is_err());
        assert!(SnowPath::parse(&format!("sha256-{}-%FF", digest())).is_err());
    }

    #[test]
    fn tree_key_parse_and_roundtrip() {
        let uncompressed = TreeKey::new(digest(), TreeCompression::None);
        assert_eq!(
            uncompressed.as_str(),
            format!("meta/trees/sha256-{}.jsonl", digest())
        );
        assert_eq!(uncompressed.compression(), TreeCompression::None);
        assert_eq!(uncompressed.s3_key(), uncompressed.as_str());
        assert_eq!(TreeKey::parse(uncompressed.as_str()).unwrap(), uncompressed);

        let compressed = TreeKey::new(digest(), TreeCompression::Zstd);
        assert_eq!(
            compressed.as_str(),
            format!("meta/trees/sha256-{}.jsonl.zst", digest())
        );
        assert_eq!(compressed.compression(), TreeCompression::Zstd);
        assert_eq!(TreeKey::parse(compressed.as_str()).unwrap(), compressed);

        assert!(TreeKey::parse("meta/trees/sha256-bad.jsonl").is_err());
        assert!(TreeKey::parse("meta/trees/sha256-bad").is_err());
        assert!(TreeKey::parse(&format!("blobs/sha256-{}.jsonl", digest())).is_err());
    }

    #[test]
    fn flake_history_key_parse_and_roundtrip() {
        let key = FlakeHistoryKey::new(7, digest());
        assert_eq!(
            key.as_str(),
            format!(
                "meta/flake-history/v00000000000000000007-sha256-{}.flake.json",
                digest()
            )
        );
        assert_eq!(key.generation(), 7);
        assert_eq!(key.digest(), &digest());
        assert_eq!(FlakeHistoryKey::parse(key.as_str()).unwrap(), key);

        assert!(FlakeHistoryKey::parse("meta/flake-history/v7-sha256-abc.flake.json").is_err());
        assert!(FlakeHistoryKey::parse(&format!(
            "meta/flake-history/v00000000000000000007-sha256-{}.json",
            digest()
        ))
        .is_err());
        assert!(FlakeHistoryKey::parse(&format!(
            "meta/flake-history/v0000000000000000000x-sha256-{}.flake.json",
            digest()
        ))
        .is_err());
    }

    #[test]
    fn relative_path_validation() {
        for valid in ["a", "a/b", "dir/file.txt", "a/./b", "a..b", ".hidden"] {
            if valid == "a/./b" {
                assert!(validate_relative_path(valid).is_err());
            } else {
                assert!(validate_relative_path(valid).is_ok(), "{valid}");
            }
        }
        for invalid in [
            "", "/abs", "a/", "a//b", ".", "..", "../a", "a/../b", "a\0b",
        ] {
            assert!(validate_relative_path(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn virtual_path_validation() {
        for valid in ["/", "/a", "/photos/2026/trip", "/a/b.txt", "/a..b"] {
            assert!(validate_virtual_path(valid).is_ok(), "{valid}");
        }
        for invalid in [
            "", "a", "//", "/a/", "/a//b", "/.", "/..", "/a/../b", "/a/./b", "/a\0b",
        ] {
            assert!(validate_virtual_path(invalid).is_err(), "{invalid}");
        }
    }
}
