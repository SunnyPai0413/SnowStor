//! Content-addressed blob hash values and their on-disk sharded layout.
//!
//! Supported hash strings have the form `<algorithm>-<64 lowercase hex>` where
//! `<algorithm>` is either `sha256` or `blake3`. On disk blobs are sharded as
//! `{hex[0..2]}/{hex[2..4]}/{algorithm}-{hex}` relative to the blobs root.

use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

use crate::error::{CoreError, CoreResult};

/// Number of lowercase hexadecimal characters in a blob digest.
pub const HASH_HEX_LEN: usize = 64;

/// Length of the `<algorithm>-` prefix (`sha256-` and `blake3-` are both 7).
const BLOB_HASH_PREFIX_LEN: usize = 7;

/// Supported blob hash algorithms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HashAlgorithm {
    /// SHA-256 (64 hex characters).
    Sha256,
    /// BLAKE3 (64 hex characters).
    Blake3,
}

impl HashAlgorithm {
    /// Return the lowercase prefix used in blob hash strings.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sha256 => "sha256",
            Self::Blake3 => "blake3",
        }
    }
}

impl fmt::Display for HashAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl PartialEq<str> for HashAlgorithm {
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for HashAlgorithm {
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl FromStr for HashAlgorithm {
    type Err = CoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "sha256" => Ok(Self::Sha256),
            "blake3" => Ok(Self::Blake3),
            _ => Err(CoreError::InvalidBlobHash),
        }
    }
}

/// A validated content-addressed blob hash: `<algorithm>-<64-lower-hex>`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlobHash {
    value: String,
    algorithm: HashAlgorithm,
}

impl BlobHash {
    /// Parse and validate a `<algorithm>-<64-lower-hex>` blob hash.
    pub fn parse(value: &str) -> CoreResult<Self> {
        let (algorithm, hex) = if let Some(rest) = value.strip_prefix("sha256-") {
            (HashAlgorithm::Sha256, rest)
        } else if let Some(rest) = value.strip_prefix("blake3-") {
            (HashAlgorithm::Blake3, rest)
        } else {
            return Err(CoreError::InvalidBlobHash);
        };

        if hex.len() != HASH_HEX_LEN
            || !hex
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            return Err(CoreError::InvalidBlobHash);
        }

        Ok(Self {
            value: value.to_string(),
            algorithm,
        })
    }

    /// Construct a blob hash from an algorithm and a lowercase hex digest.
    pub fn new(algorithm: HashAlgorithm, hex: &str) -> CoreResult<Self> {
        Self::parse(&format!("{algorithm}-{hex}"))
    }

    /// Compute the SHA-256 blob hash for raw `bytes`.
    pub fn sha256_from_bytes(bytes: &[u8]) -> Self {
        let hex = hex::encode(Sha256::digest(bytes));
        Self {
            value: format!("sha256-{hex}"),
            algorithm: HashAlgorithm::Sha256,
        }
    }

    /// Return the hash algorithm of this blob hash.
    pub fn algorithm(&self) -> HashAlgorithm {
        self.algorithm
    }

    /// Return the 64-character lowercase hex digest segment.
    pub fn hex(&self) -> &str {
        &self.value[BLOB_HASH_PREFIX_LEN..]
    }

    /// Return the blob file name `{algorithm}-{hex}`.
    pub fn file_name(&self) -> String {
        format!("{}-{}", self.algorithm, self.hex())
    }

    /// Return the path relative to the blobs root:
    /// `{hex[0..2]}/{hex[2..4]}/{algorithm}-{hex}`.
    pub fn blob_rel_path(&self) -> PathBuf {
        let hex = self.hex();
        PathBuf::from(&hex[0..2])
            .join(&hex[2..4])
            .join(self.file_name())
    }

    /// Return the full hash string `<algorithm>-<hex>`.
    pub fn as_str(&self) -> &str {
        &self.value
    }
}

impl fmt::Display for BlobHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.value)
    }
}

impl FromStr for BlobHash {
    type Err = CoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl AsRef<str> for BlobHash {
    fn as_ref(&self) -> &str {
        &self.value
    }
}

impl Serialize for BlobHash {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.value)
    }
}

impl<'de> Deserialize<'de> for BlobHash {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        BlobHash::parse(&value).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    fn hex(char: char) -> String {
        char.to_string().repeat(HASH_HEX_LEN)
    }

    #[test]
    fn parses_sha256_and_blake3_and_exposes_segments() {
        let sha = format!("sha256-{}", hex('a'));
        let parsed = BlobHash::parse(&sha).unwrap();
        assert_eq!(parsed.as_str(), sha);
        assert_eq!(parsed.algorithm(), HashAlgorithm::Sha256);
        assert_eq!(parsed.algorithm().as_str(), "sha256");
        assert_eq!(parsed.hex(), hex('a'));
        assert_eq!(parsed.file_name(), format!("sha256-{}", hex('a')));
        assert_eq!(parsed.to_string(), sha);

        let blake = format!("blake3-{}", hex('0'));
        let parsed = BlobHash::parse(&blake).unwrap();
        assert_eq!(parsed.algorithm(), HashAlgorithm::Blake3);
        assert_eq!(parsed.hex(), hex('0'));
        assert_eq!(parsed.file_name(), format!("blake3-{}", hex('0')));

        assert_eq!(
            parsed,
            BlobHash::new(HashAlgorithm::Blake3, &hex('0')).unwrap()
        );
        assert_eq!(
            parsed,
            blake.parse::<BlobHash>().expect("FromStr roundtrip")
        );
    }

    #[test]
    fn sharded_blob_relative_path_layout() {
        let digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let sha = BlobHash::parse(&format!("sha256-{digest}")).unwrap();
        assert_eq!(
            sha.blob_rel_path(),
            PathBuf::from(
                "01/23/sha256-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            )
        );
        let blake = BlobHash::parse(&format!("blake3-{digest}")).unwrap();
        assert_eq!(
            blake.blob_rel_path(),
            PathBuf::from(
                "01/23/blake3-0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
            )
        );

        // A digest beginning with repeated characters still yields 2-char shards.
        let repeated = BlobHash::parse(&format!("sha256-{}", hex('f'))).unwrap();
        assert_eq!(
            repeated.blob_rel_path(),
            PathBuf::from(format!("ff/ff/sha256-{}", hex('f')))
        );
    }

    #[test]
    fn sha256_from_bytes_matches_known_vector() {
        let hash = BlobHash::sha256_from_bytes(b"hello");
        assert_eq!(
            hash.as_str(),
            "sha256-2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
        assert_eq!(hash.algorithm(), HashAlgorithm::Sha256);
        assert_eq!(
            BlobHash::sha256_from_bytes(b"").as_str(),
            "sha256-e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn rejects_malformed_blob_hashes() {
        let good = hex('a');
        let invalid = [
            String::new(),
            "sha256-".to_string(),
            format!("sha256-{}", &good[..63]),
            format!("sha256-{}", format!("{good}0")),
            format!("sha256-{}", good.to_uppercase()),
            format!("sha256-{}", "g".repeat(64)),
            format!("md5-{}", hex('a')),
            format!("SHA256-{}", hex('a')),
            format!("sha256_{}", hex('a')),
            format!("sha256-{}-extra", hex('a')),
            format!("sha256-{}-", hex('a')),
            format!(" blake3-{}", hex('a')),
            format!("blake3-{} ", hex('a')),
            format!("blake3-{}", "A".repeat(64)),
            format!("sha256-{}", "é".repeat(32)),
        ];
        for value in invalid {
            assert_eq!(
                BlobHash::parse(&value),
                Err(CoreError::InvalidBlobHash),
                "expected invalid: {value:?}"
            );
        }
    }

    #[test]
    fn serde_and_ordering_are_stable() {
        let a = BlobHash::parse(&format!("sha256-{}", hex('1'))).unwrap();
        let b = BlobHash::parse(&format!("blake3-{}", hex('2'))).unwrap();
        assert_ne!(a, b);

        let json = serde_json::to_string(&a).unwrap();
        assert_eq!(json, format!("\"sha256-{}\"", hex('1')));
        assert_eq!(serde_json::from_str::<BlobHash>(&json).unwrap(), a);
        assert!(serde_json::from_str::<BlobHash>("\"sha256-bad\"").is_err());

        let mut set = HashSet::new();
        assert!(set.insert(a.clone()));
        assert!(!set.insert(a));
    }

    #[test]
    fn algorithm_parsing_and_display() {
        assert_eq!(
            "sha256".parse::<HashAlgorithm>().unwrap(),
            HashAlgorithm::Sha256
        );
        assert_eq!(
            "blake3".parse::<HashAlgorithm>().unwrap(),
            HashAlgorithm::Blake3
        );
        assert!("md5".parse::<HashAlgorithm>().is_err());
        assert_eq!(HashAlgorithm::Sha256.to_string(), "sha256");
        assert_eq!(HashAlgorithm::Blake3.to_string(), "blake3");
    }
}
