//! Domain models, identifiers, hashes, path validation, and DB records.
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Result};
use chrono::DateTime;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};

pub const HASH_HEX_LEN: usize = 64;
pub const MAX_TREE_NAME_LEN: usize = 64;
pub const MAX_UNIX_MODE: u32 = 0o7777;
pub const ULID_LEN: usize = 26;
pub const DEFAULT_SEARCH_LIMIT: usize = 50;
pub const MAX_SEARCH_LIMIT: usize = 200;
const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

pub fn clamp_search_limit(limit: Option<usize>) -> usize {
    limit
        .unwrap_or(DEFAULT_SEARCH_LIMIT)
        .clamp(1, MAX_SEARCH_LIMIT)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HashAlgorithm {
    Sha256,
    Blake3,
}
impl HashAlgorithm {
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
impl FromStr for HashAlgorithm {
    type Err = anyhow::Error;
    fn from_str(v: &str) -> Result<Self> {
        match v {
            "sha256" => Ok(Self::Sha256),
            "blake3" => Ok(Self::Blake3),
            _ => bail!("invalid blob hash algorithm {v:?}"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlobHash {
    value: String,
    algorithm: HashAlgorithm,
}
impl BlobHash {
    pub fn parse(value: &str) -> Result<Self> {
        let (algorithm, hex) = if let Some(rest) = value.strip_prefix("sha256-") {
            (HashAlgorithm::Sha256, rest)
        } else if let Some(rest) = value.strip_prefix("blake3-") {
            (HashAlgorithm::Blake3, rest)
        } else {
            bail!("invalid blob hash: {value:?}");
        };
        ensure!(
            hex.len() == HASH_HEX_LEN
                && hex
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid blob hash: {value:?}"
        );
        Ok(Self {
            value: value.to_string(),
            algorithm,
        })
    }
    pub fn new(algorithm: HashAlgorithm, hex: &str) -> Result<Self> {
        Self::parse(&format!("{algorithm}-{hex}"))
    }
    pub fn sha256_from_bytes(bytes: &[u8]) -> Self {
        let hex = hex::encode(Sha256::digest(bytes));
        Self {
            value: format!("sha256-{hex}"),
            algorithm: HashAlgorithm::Sha256,
        }
    }
    pub fn algorithm(&self) -> HashAlgorithm {
        self.algorithm
    }
    pub fn hex(&self) -> &str {
        &self.value[7..]
    }
    pub fn file_name(&self) -> String {
        format!("{}-{}", self.algorithm, self.hex())
    }
    pub fn blob_rel_path(&self) -> PathBuf {
        let h = self.hex();
        PathBuf::from(&h[0..2])
            .join(&h[2..4])
            .join(self.file_name())
    }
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
    type Err = anyhow::Error;
    fn from_str(v: &str) -> Result<Self> {
        Self::parse(v)
    }
}
impl AsRef<str> for BlobHash {
    fn as_ref(&self) -> &str {
        &self.value
    }
}
impl Serialize for BlobHash {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.value)
    }
}
impl<'de> Deserialize<'de> for BlobHash {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let v = String::deserialize(d)?;
        Self::parse(&v).map_err(serde::de::Error::custom)
    }
}

pub fn validate_virtual_path(path: &str) -> Result<()> {
    let bad = path.is_empty()
        || path.contains('\0')
        || path.contains('\\')
        || path.starts_with('/')
        || path.ends_with('/')
        || path
            .split('/')
            .any(|s| s.is_empty() || s == "." || s == "..");
    if bad {
        bail!("invalid virtual path: {path:?}");
    }
    Ok(())
}
pub fn validate_tree_name(name: &str) -> Result<()> {
    let b = name.as_bytes();
    let ok = !b.is_empty()
        && b.len() <= MAX_TREE_NAME_LEN
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b[1..].iter().all(|x| {
            x.is_ascii_lowercase() || x.is_ascii_digit() || matches!(x, b'.' | b'_' | b'-')
        });
    if !ok {
        bail!("invalid tree name: {name:?}");
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EntityKind {
    File,
    Group,
    Symlink,
}
impl EntityKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Group => "group",
            Self::Symlink => "symlink",
        }
    }
}
impl fmt::Display for EntityKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
impl FromStr for EntityKind {
    type Err = anyhow::Error;
    fn from_str(v: &str) -> Result<Self> {
        match v {
            "file" => Ok(Self::File),
            "group" => Ok(Self::Group),
            "symlink" => Ok(Self::Symlink),
            other => bail!("invalid entity kind {other:?}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntityMeta {
    pub mtime: String,
    pub mode: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub symlink_target: Option<String>,
}
impl EntityMeta {
    pub fn validate(&self, kind: EntityKind) -> Result<()> {
        ensure!(
            self.mode <= MAX_UNIX_MODE,
            "invalid entity metadata: mode out of range"
        );
        ensure!(
            !self.mtime.is_empty() && DateTime::parse_from_rfc3339(&self.mtime).is_ok(),
            "invalid entity metadata: bad mtime"
        );
        match (kind, &self.symlink_target) {
            (EntityKind::Symlink, Some(t)) => ensure!(
                !t.is_empty() && !t.contains('\0'),
                "invalid entity metadata: bad symlink target"
            ),
            (EntityKind::Symlink, None) => bail!("invalid entity metadata: missing symlink target"),
            (_, Some(_)) => bail!("invalid entity metadata: unexpected symlink target"),
            (_, None) => {}
        }
        Ok(())
    }
    pub fn to_json(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
    pub fn from_json_validated(j: &str, k: EntityKind) -> Result<Self> {
        let m: Self = serde_json::from_str(j)?;
        m.validate(k)?;
        Ok(m)
    }
}

fn random_bytes<const N: usize>() -> [u8; N] {
    let mut out = [0u8; N];
    let mut filled = 0usize;
    while filled < N {
        let rc = unsafe {
            libc::getrandom(
                out[filled..].as_mut_ptr().cast::<libc::c_void>(),
                N - filled,
                0,
            )
        };
        if rc > 0 {
            filled += rc as usize;
        } else {
            let mut seed = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(1);
            for slot in &mut out[filled..] {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                *slot = (seed >> 33) as u8;
            }
            break;
        }
    }
    out
}
pub fn generate_ulid() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let r = random_bytes::<10>();
    let mut v: u128 = u128::from(millis & 0xFFFF_FFFF_FFFF) << 80;
    for (i, b) in r.iter().enumerate() {
        v |= u128::from(*b) << (8 * (9 - i));
    }
    let mut out = [0u8; ULID_LEN];
    for slot in out.iter_mut().rev() {
        *slot = CROCKFORD[(v & 31) as usize];
        v >>= 5;
    }
    String::from_utf8(out.to_vec()).expect("Crockford alphabet is ASCII")
}
pub fn validate_ulid(value: &str) -> Result<()> {
    let b = value.as_bytes();
    if b.len() != ULID_LEN
        || !(b'0'..=b'7').contains(&b[0])
        || !b.iter().all(|x| CROCKFORD.contains(x))
    {
        bail!("invalid ULID: {value:?}");
    }
    Ok(())
}
pub fn is_valid_ulid(v: &str) -> bool {
    validate_ulid(v).is_ok()
}
pub fn ulid_timestamp_millis(v: &str) -> Result<u64> {
    validate_ulid(v)?;
    let mut m = 0u64;
    for b in v.as_bytes().iter().take(10) {
        let i = CROCKFORD
            .iter()
            .position(|c| c == b)
            .ok_or_else(|| anyhow::anyhow!("invalid ULID"))? as u64;
        m = (m << 5) | i;
    }
    Ok(m)
}
pub fn generate_uuid_v4() -> String {
    let mut b = random_bytes::<16>();
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex::encode(b);
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}
pub fn new_entity_id() -> String {
    generate_uuid_v4()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum VecBackend {
    SqliteVec,
    ExactCosine,
}
impl VecBackend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SqliteVec => "sqlite-vec",
            Self::ExactCosine => "exact-cosine",
        }
    }
}
impl fmt::Display for VecBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AiSemanticStatus {
    Pending,
    Done,
    Ignored,
}
impl AiSemanticStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Done => "done",
            Self::Ignored => "ignored",
        }
    }
}
impl fmt::Display for AiSemanticStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
impl FromStr for AiSemanticStatus {
    type Err = anyhow::Error;
    fn from_str(v: &str) -> Result<Self> {
        match v {
            "pending" => Ok(Self::Pending),
            "done" => Ok(Self::Done),
            "ignored" => Ok(Self::Ignored),
            other => bail!("unknown AI semantic status {other:?}"),
        }
    }
}

pub use crate::db::records::*;
