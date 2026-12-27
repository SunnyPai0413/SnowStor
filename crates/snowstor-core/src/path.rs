//! POSIX virtual path and tree name validators.
//!
//! Virtual paths are relative UTF-8 paths without leading/trailing slashes,
//! empty segments, `.`/`..` segments, NUL bytes, or backslashes. Tree names
//! must match `^[a-z0-9][a-z0-9._-]{0,63}$`.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::{CoreError, CoreResult};

/// Maximum length of a tree name in bytes/characters.
pub const MAX_TREE_NAME_LEN: usize = 64;

/// Validate a normalized POSIX virtual path relative to a tree root.
///
/// Rejects empty paths, leading or trailing `/`, empty segments (`//`), `.`
/// and `..` segments, NUL bytes, and backslashes.
pub fn validate_virtual_path(path: &str) -> CoreResult<()> {
    if path.is_empty() || path.contains('\0') || path.contains('\\') {
        return Err(CoreError::InvalidVirtualPath);
    }
    if path.starts_with('/') || path.ends_with('/') {
        return Err(CoreError::InvalidVirtualPath);
    }
    for segment in path.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(CoreError::InvalidVirtualPath);
        }
    }
    Ok(())
}

/// Validate a tree name against `^[a-z0-9][a-z0-9._-]{0,63}$`.
pub fn validate_tree_name(name: &str) -> CoreResult<()> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_TREE_NAME_LEN {
        return Err(CoreError::InvalidTreeName);
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(CoreError::InvalidTreeName);
    }
    if !bytes[1..].iter().all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
    }) {
        return Err(CoreError::InvalidTreeName);
    }
    Ok(())
}

/// A validated tree name.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TreeName(String);

impl TreeName {
    /// Parse and validate a tree name.
    pub fn parse(value: &str) -> CoreResult<Self> {
        validate_tree_name(value)?;
        Ok(Self(value.to_string()))
    }

    /// Return the validated tree name as a string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TreeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for TreeName {
    type Err = CoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value)
    }
}

impl TryFrom<String> for TreeName {
    type Error = CoreError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<TreeName> for String {
    fn from(value: TreeName) -> Self {
        value.0
    }
}

impl AsRef<str> for TreeName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_virtual_paths() {
        for valid in [
            "a",
            "a/b",
            "dir/file.txt",
            "a..b",
            ".hidden",
            "...",
            "a/b c/d",
            "photos/2026/trip",
            "a/b/é",
        ] {
            assert_eq!(
                validate_virtual_path(valid),
                Ok(()),
                "expected valid virtual path: {valid:?}"
            );
        }
    }

    #[test]
    fn invalid_virtual_paths() {
        for invalid in [
            "", "/", "/a", "a/", "//", "a//b", ".", "..", "../a", "a/../b", "a/./b", "a/..",
            "a\\b", "a\0b", "a/b\\c", "a/b\0c",
        ] {
            assert_eq!(
                validate_virtual_path(invalid),
                Err(CoreError::InvalidVirtualPath),
                "expected invalid virtual path: {invalid:?}"
            );
        }
    }

    #[test]
    fn valid_tree_names() {
        for valid in [
            "a",
            "0",
            "inbox",
            "v1",
            "my-tree_1.2",
            "a.b",
            "a_b",
            "a-b",
            &"a".repeat(MAX_TREE_NAME_LEN),
        ] {
            assert_eq!(
                validate_tree_name(valid),
                Ok(()),
                "expected valid tree name: {valid:?}"
            );
        }
    }

    #[test]
    fn v1_is_a_regular_tree_name() {
        assert_eq!(validate_tree_name("v1"), Ok(()));
        let name = TreeName::parse("v1").unwrap();
        assert_eq!(name.as_str(), "v1");
        assert_eq!(name.to_string(), "v1");
        assert_eq!("v1".parse::<TreeName>().unwrap(), name);
    }

    #[test]
    fn invalid_tree_names() {
        let too_long = "a".repeat(MAX_TREE_NAME_LEN + 1);
        for invalid in [
            "",
            ".hidden",
            "-dash",
            "_underscore",
            "Upper",
            "has space",
            "has/slash",
            "has:colon",
            "inbox!",
            "é",
            "a\nb",
            too_long.as_str(),
        ] {
            assert_eq!(
                validate_tree_name(invalid),
                Err(CoreError::InvalidTreeName),
                "expected invalid tree name: {invalid:?}"
            );
        }
    }

    #[test]
    fn tree_name_type_roundtrips_through_strings_and_serde() {
        let name = TreeName::parse("photos-2026").unwrap();
        assert_eq!(name.as_str(), "photos-2026");
        assert_eq!(name.to_string(), "photos-2026");
        assert_eq!("photos-2026".parse::<TreeName>().unwrap(), name);
        assert_eq!(TreeName::try_from("photos-2026".to_string()).unwrap(), name);
        assert_eq!(String::from(name.clone()), "photos-2026");

        let json = serde_json::to_string(&name).unwrap();
        assert_eq!(json, "\"photos-2026\"");
        assert_eq!(serde_json::from_str::<TreeName>(&json).unwrap(), name);
        assert!(serde_json::from_str::<TreeName>("\"Bad/Name\"").is_err());
        assert_eq!(TreeName::parse("Bad"), Err(CoreError::InvalidTreeName));
    }
}
