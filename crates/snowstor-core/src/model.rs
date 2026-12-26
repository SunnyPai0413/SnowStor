//! Core entity kinds and POSIX metadata carried in `entities.meta_json`.
//!
//! Only `mtime`, Unix `mode` (permission and special bits, `0o7777`), optional
//! `uid`/`gid`, and `symlink_target` (required for symlinks) are tracked.
//! Extended attributes, ACLs, and hardlink groups are intentionally rejected.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::{CoreError, CoreResult};

/// Maximum allowed Unix mode value (`0o7777`).
pub const MAX_UNIX_MODE: u32 = 0o7777;

/// The kind of entity stored in `entities.kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EntityKind {
    /// A regular file (or the directory/group represented by a tree entry).
    File,
    /// A group / directory entity.
    Group,
    /// A symbolic link; its target lives in `meta_json.symlink_target`.
    Symlink,
}

impl EntityKind {
    /// Return the lowercase database representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Group => "group",
            Self::Symlink => "symlink",
        }
    }

    /// Return whether this entity kind is a symbolic link.
    pub const fn is_symlink(self) -> bool {
        matches!(self, Self::Symlink)
    }
}

impl fmt::Display for EntityKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for EntityKind {
    type Err = CoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "file" => Ok(Self::File),
            "group" => Ok(Self::Group),
            "symlink" => Ok(Self::Symlink),
            _ => Err(CoreError::InvalidEntityMeta),
        }
    }
}

/// POSIX metadata persisted in `entities.meta_json`.
///
/// Unknown fields (including `xattr`, `acl`, `hardlink`, and `hardlinks`) are
/// rejected during deserialization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntityMeta {
    /// Modification time as an RFC 3339 timestamp.
    pub mtime: String,
    /// Unix mode bits (`0o0000..=0o7777`).
    pub mode: u32,
    /// Optional owning user id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
    /// Optional owning group id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gid: Option<u32>,
    /// Symlink target; required when the entity kind is [`EntityKind::Symlink`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symlink_target: Option<String>,
}

impl EntityMeta {
    /// Validate metadata against the owning entity kind.
    pub fn validate(&self, kind: EntityKind) -> CoreResult<()> {
        if self.mode > MAX_UNIX_MODE {
            return Err(CoreError::InvalidEntityMeta);
        }
        if self.mtime.is_empty() || chrono::DateTime::parse_from_rfc3339(&self.mtime).is_err() {
            return Err(CoreError::InvalidEntityMeta);
        }
        match (kind, &self.symlink_target) {
            (EntityKind::Symlink, Some(target)) => {
                if target.is_empty() || target.contains('\0') {
                    return Err(CoreError::InvalidEntityMeta);
                }
            }
            (EntityKind::Symlink, None) => return Err(CoreError::InvalidEntityMeta),
            (_, Some(_)) => return Err(CoreError::InvalidEntityMeta),
            (_, None) => {}
        }
        Ok(())
    }

    /// Alias for [`EntityMeta::validate`].
    pub fn validate_for_kind(&self, kind: EntityKind) -> CoreResult<()> {
        self.validate(kind)
    }

    /// Serialize metadata to compact JSON for `meta_json`.
    pub fn to_json(&self) -> CoreResult<String> {
        serde_json::to_string(self).map_err(|_| CoreError::Serialization)
    }

    /// Deserialize metadata from `meta_json` without kind validation.
    pub fn from_json(json: &str) -> CoreResult<Self> {
        serde_json::from_str(json).map_err(|_| CoreError::Serialization)
    }

    /// Deserialize metadata from `meta_json` and validate it for `kind`.
    pub fn from_json_validated(json: &str, kind: EntityKind) -> CoreResult<Self> {
        let meta = Self::from_json(json)?;
        meta.validate(kind)?;
        Ok(meta)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_meta() -> EntityMeta {
        EntityMeta {
            mtime: "2026-12-25T00:00:00Z".to_string(),
            mode: 0o644,
            uid: Some(1000),
            gid: Some(1000),
            symlink_target: None,
        }
    }

    #[test]
    fn entity_kind_serialization_and_parsing() {
        for (kind, text) in [
            (EntityKind::File, "file"),
            (EntityKind::Group, "group"),
            (EntityKind::Symlink, "symlink"),
        ] {
            assert_eq!(kind.as_str(), text);
            assert_eq!(kind.to_string(), text);
            assert_eq!(text.parse::<EntityKind>().unwrap(), kind);
            assert_eq!(serde_json::to_string(&kind).unwrap(), format!("\"{text}\""));
            assert_eq!(
                serde_json::from_str::<EntityKind>(&format!("\"{text}\"")).unwrap(),
                kind
            );
        }
        assert!(!EntityKind::File.is_symlink());
        assert!(!EntityKind::Group.is_symlink());
        assert!(EntityKind::Symlink.is_symlink());
        assert!("directory".parse::<EntityKind>().is_err());
        assert!(serde_json::from_str::<EntityKind>("\"other\"").is_err());
    }

    #[test]
    fn accepts_valid_file_group_and_symlink_metadata() {
        let meta = valid_meta();
        assert_eq!(meta.validate(EntityKind::File), Ok(()));
        assert_eq!(meta.validate(EntityKind::Group), Ok(()));

        let minimal = EntityMeta {
            mtime: "2026-12-25T01:02:03.123+08:00".to_string(),
            mode: 0o7777,
            uid: None,
            gid: None,
            symlink_target: None,
        };
        assert_eq!(minimal.validate(EntityKind::File), Ok(()));

        let symlink = EntityMeta {
            mtime: "2026-12-25T00:00:00Z".to_string(),
            mode: 0o777,
            uid: None,
            gid: None,
            symlink_target: Some("target/file.txt".to_string()),
        };
        assert_eq!(symlink.validate(EntityKind::Symlink), Ok(()));
    }

    #[test]
    fn rejects_out_of_range_mode_and_bad_mtime() {
        let mut meta = valid_meta();
        meta.mode = 0o10000;
        assert_eq!(
            meta.validate(EntityKind::File),
            Err(CoreError::InvalidEntityMeta)
        );

        meta.mode = 0o644;
        meta.mtime = "not-a-timestamp".to_string();
        assert_eq!(
            meta.validate(EntityKind::File),
            Err(CoreError::InvalidEntityMeta)
        );

        meta.mtime = "2026-12-25".to_string();
        assert_eq!(
            meta.validate(EntityKind::File),
            Err(CoreError::InvalidEntityMeta)
        );

        meta.mtime = String::new();
        assert_eq!(
            meta.validate(EntityKind::File),
            Err(CoreError::InvalidEntityMeta)
        );
    }

    #[test]
    fn symlink_target_is_required_only_for_symlinks() {
        let symlink = EntityMeta {
            mtime: "2026-12-25T00:00:00Z".to_string(),
            mode: 0o777,
            uid: None,
            gid: None,
            symlink_target: Some("target".to_string()),
        };
        assert_eq!(symlink.validate(EntityKind::Symlink), Ok(()));
        // A regular file/group must not carry a symlink target.
        assert_eq!(
            symlink.validate(EntityKind::File),
            Err(CoreError::InvalidEntityMeta)
        );
        assert_eq!(
            symlink.validate(EntityKind::Group),
            Err(CoreError::InvalidEntityMeta)
        );

        let missing = EntityMeta {
            symlink_target: None,
            ..symlink.clone()
        };
        assert_eq!(
            missing.validate(EntityKind::Symlink),
            Err(CoreError::InvalidEntityMeta)
        );
        assert_eq!(missing.validate(EntityKind::File), Ok(()));

        let empty = EntityMeta {
            symlink_target: Some(String::new()),
            ..symlink.clone()
        };
        assert_eq!(
            empty.validate(EntityKind::Symlink),
            Err(CoreError::InvalidEntityMeta)
        );

        let nul = EntityMeta {
            symlink_target: Some("bad\0target".to_string()),
            ..symlink
        };
        assert_eq!(
            nul.validate(EntityKind::Symlink),
            Err(CoreError::InvalidEntityMeta)
        );
    }

    #[test]
    fn deserialization_rejects_forbidden_and_unknown_fields() {
        let base = r#""mtime":"2026-12-25T00:00:00Z","mode":420"#;
        for forbidden in ["xattr", "acl", "hardlink", "hardlinks", "unknown_field"] {
            let json = format!("{{{base},\"{forbidden}\":{{}}}}");
            assert!(
                serde_json::from_str::<EntityMeta>(&json).is_err(),
                "field {forbidden} must be rejected"
            );
        }

        // Missing required fields are also rejected.
        assert!(serde_json::from_str::<EntityMeta>(r#"{"mode":420}"#).is_err());
        assert!(serde_json::from_str::<EntityMeta>(r#"{"mtime":"2026-12-25T00:00:00Z"}"#).is_err());

        let ok = format!(r#"{{{base},"uid":1000,"symlink_target":null}}"#);
        let meta: EntityMeta = serde_json::from_str(&ok).unwrap();
        assert_eq!(meta.mode, 0o644);
        assert_eq!(meta.uid, Some(1000));
        assert_eq!(meta.gid, None);
        assert_eq!(meta.symlink_target, None);
    }

    #[test]
    fn json_roundtrip_and_optional_fields_are_omitted() {
        let meta = valid_meta();
        let json = meta.to_json().unwrap();
        assert!(json.contains("\"mtime\":\"2026-12-25T00:00:00Z\""));
        assert!(json.contains("\"mode\":420"));
        assert!(json.contains("\"uid\":1000"));
        assert!(json.contains("\"gid\":1000"));
        assert!(!json.contains("symlink_target"));
        assert_eq!(EntityMeta::from_json(&json).unwrap(), meta);
        assert_eq!(
            EntityMeta::from_json_validated(&json, EntityKind::File).unwrap(),
            meta
        );

        let minimal = EntityMeta {
            mtime: "2026-12-25T00:00:00Z".to_string(),
            mode: 0o600,
            uid: None,
            gid: None,
            symlink_target: None,
        };
        let minimal_json = minimal.to_json().unwrap();
        assert!(!minimal_json.contains("uid"));
        assert!(!minimal_json.contains("gid"));
        assert!(!minimal_json.contains("symlink_target"));
        assert_eq!(EntityMeta::from_json(&minimal_json).unwrap(), minimal);
    }
}
