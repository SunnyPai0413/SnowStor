//! 领域核心数据类型、格式校验、安全随机 ID 生成器与数据库记录结构。
//! - 管什么：定义 `BlobHash`、`EntityMeta`、虚拟路径/树名/源 ID/仓库暗号的统一校验规则，以及各层传递的数据记录。
//! - 会改哪里：纯内存数据结构与校验逻辑，不碰硬盘也不碰 SQLite（仅生成 ID 时向内核申请随机字节）。
//! - 绝不会碰什么：随机数获取失败直接 panic（fail-closed），绝不降级成弱伪随机；`EntityMeta` 拒绝未知扩展字段。
use anyhow::{bail, ensure, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};
pub const HASH_HEX_LEN: usize = 64;
pub const MAX_TREE_NAME_LEN: usize = 64;
pub const MAX_UNIX_MODE: u32 = 0o7777;
pub const ULID_LEN: usize = 26;
pub const DEFAULT_SEARCH_LIMIT: usize = 50;
pub const MAX_SEARCH_LIMIT: usize = 200;
pub const MAX_DURATION_SECS: u64 = 100 * 365 * 24 * 3600;
pub const STORE_ID_HEX_LEN: usize = 32;
const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
pub fn clamp_search_limit(limit: Option<usize>) -> usize {
    let n = limit.unwrap_or(DEFAULT_SEARCH_LIMIT);
    n.clamp(1, MAX_SEARCH_LIMIT)
}
/// 校验数据库里的虚拟路径：仅 `/` 分段，段内 `\` 是普通字符；禁止前导/尾随 `/`、空段、`.`、`..` 和 NUL。
pub fn validate_virtual_path(path: &str) -> Result<()> {
    let ok = !path.contains('\0')
        && path.trim_matches('/') == path
        && path.split('/').all(|s| !matches!(s, "" | "." | ".."));
    ensure!(ok, "invalid virtual path: {path:?}");
    Ok(())
}
fn validate_name(name: &str, max: usize, tree: bool, label: &str) -> Result<()> {
    let b = name.as_bytes();
    let alpha = |c: u8| c.is_ascii_alphanumeric() && (!tree || !c.is_ascii_uppercase());
    let suffix = |c: u8| alpha(c) || matches!(c, b'.' | b'_' | b'-');
    let ok = (1..=max).contains(&b.len()) && alpha(b[0]) && b[1..].iter().all(|&c| suffix(c));
    ensure!(ok, "invalid {label}: {name:?}");
    Ok(())
}
pub fn validate_tree_name(name: &str) -> Result<()> {
    validate_name(name, MAX_TREE_NAME_LEN, true, "tree name")
}
pub fn validate_source_id(id: &str) -> Result<()> {
    validate_name(id, 64, false, "source id")
}
fn is_lower_hex(s: &str) -> bool {
    s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}
pub fn validate_store_id(id: &str) -> Result<()> {
    let ok = id.len() == STORE_ID_HEX_LEN && is_lower_hex(id);
    ensure!(ok, "invalid store id: {id:?}");
    Ok(())
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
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
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlobHash {
    value: String,
    algorithm: HashAlgorithm,
}
impl BlobHash {
    pub fn parse(value: &str) -> Result<Self> {
        let (algorithm, hex) = match value.split_once('-') {
            Some(("sha256", hex)) => (HashAlgorithm::Sha256, hex),
            Some(("blake3", hex)) => (HashAlgorithm::Blake3, hex),
            _ => bail!("invalid blob hash: {value:?}"),
        };
        let valid = hex.len() == HASH_HEX_LEN && is_lower_hex(hex);
        ensure!(valid, "invalid blob hash: {value:?}");
        Ok(Self {
            value: value.to_string(),
            algorithm,
        })
    }
    pub fn new(algorithm: HashAlgorithm, hex: &str) -> Result<Self> {
        Self::parse(&format!("{}-{hex}", algorithm.as_str()))
    }
    pub fn sha256_from_bytes(bytes: &[u8]) -> Self {
        Self::new(HashAlgorithm::Sha256, &hex::encode(Sha256::digest(bytes)))
            .expect("sha256 digest is 32 bytes")
    }
    pub fn algorithm(&self) -> HashAlgorithm {
        self.algorithm
    }
    pub fn hex(&self) -> &str {
        self.value.split_once('-').expect("validated").1
    }
    pub fn shard_parts(&self) -> (&str, &str, &str) {
        let h = self.hex();
        (&h[0..2], &h[2..4], self.as_str())
    }
    pub fn blob_rel_path(&self) -> PathBuf {
        let (a, b, name) = self.shard_parts();
        PathBuf::from(a).join(b).join(name)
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
macro_rules! str_enum {
    ($(#[$m:meta])* $name:ident, $err:literal, $($variant:ident => $s:literal),+ $(,)?) => {
        $(#[$m])*
        pub enum $name { $($variant),+ }
        impl $name {
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $s),+ }
            }
        }
        impl FromStr for $name {
            type Err = anyhow::Error;
            fn from_str(v: &str) -> Result<Self> {
                match v {
                    $($s => Ok(Self::$variant),)+
                    other => bail!(concat!($err, " {:?}"), other),
                }
            }
        }
    };
}
str_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all = "lowercase")]
    EntityKind, "invalid entity kind",
    File => "file",
    Group => "group",
    Symlink => "symlink",
}
impl fmt::Display for EntityKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
/// 实体元数据白名单（`deny_unknown_fields`）：只收 `mtime`/`mode`/`uid`/`gid`/`symlink_target`，拒绝 `xattr`/`acl` 等未支持字段。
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
        let mode_ok = self.mode <= MAX_UNIX_MODE;
        ensure!(mode_ok, "invalid entity metadata: mode out of range");
        let mtime = DateTime::parse_from_rfc3339(&self.mtime);
        ensure!(mtime.is_ok(), "invalid entity metadata: bad mtime");
        match (kind, &self.symlink_target) {
            (EntityKind::Symlink, Some(t)) if !t.is_empty() && !t.contains('\0') => Ok(()),
            (EntityKind::Symlink, Some(_)) => bail!("invalid entity metadata: bad symlink target"),
            (EntityKind::Symlink, None) => bail!("invalid entity metadata: missing symlink target"),
            (_, Some(_)) => bail!("invalid entity metadata: unexpected symlink target"),
            (_, None) => Ok(()),
        }
    }
    pub fn to_json(&self) -> Result<String> {
        Ok(serde_json::to_string(self)?)
    }
    pub fn from_json_validated(j: &str, k: EntityKind) -> Result<Self> {
        let m: Self = serde_json::from_str(j)?;
        m.validate(k).map(|()| m)
    }
}
str_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
    #[serde(rename_all="lowercase")]
    AiSemanticStatus, "unknown AI semantic status",
    Pending => "pending",
    Done => "done",
    Ignored => "ignored",
}
/// 向内核申请真随机字节（供 ULID、实体 UUID 和仓库 `store_id` 暗号使用）：被信号打断则重试，其他失败直接 panic 绝不降级弱随机。
fn random_bytes<const N: usize>() -> [u8; N] {
    let mut out = [0u8; N];
    let mut filled = 0usize;
    while filled < N {
        // 调用 Linux `getrandom` 获取密码学级随机字节，flags=0 表示等待内核熵池就绪。
        match unsafe { libc::getrandom(out[filled..].as_mut_ptr().cast(), N - filled, 0) } {
            n @ 1.. => filled += n as usize,
            -1 if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted => {}
            _ => panic!("getrandom failed: {}", std::io::Error::last_os_error()),
        }
    }
    out
}
pub fn generate_ulid() -> String {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    let millis = elapsed.map_or(0, |d| d.as_millis() as u64);
    let mut buf = [0u8; 16];
    buf[6..].copy_from_slice(&random_bytes::<10>());
    let mut v = u128::from_be_bytes(buf) | (u128::from(millis & 0xFFFF_FFFF_FFFF) << 80);
    let mut out = [0u8; ULID_LEN];
    for slot in out.iter_mut().rev() {
        *slot = CROCKFORD[(v & 31) as usize];
        v >>= 5;
    }
    std::str::from_utf8(&out).unwrap().to_owned()
}
pub fn new_entity_id() -> String {
    let mut b = random_bytes::<16>();
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex::encode(b);
    let (a, b, c, d, e) = (&h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..]);
    format!("{a}-{b}-{c}-{d}-{e}")
}
pub fn generate_store_id() -> String {
    hex::encode(random_bytes::<16>())
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlitePragmaStatus {
    pub journal_mode: String,
    pub synchronous: i64,
    pub foreign_keys: bool,
    pub busy_timeout: i64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaMigrationRecord {
    pub version: u32,
    pub applied_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobRecord {
    pub hash: BlobHash,
    pub size: u64,
    pub created_at: DateTime<Utc>,
    pub verified_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntityRecord {
    pub id: String,
    pub kind: EntityKind,
    pub blob_hash: Option<BlobHash>,
    pub meta: EntityMeta,
    pub meta_json: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEntityInput {
    pub id: Option<String>,
    pub kind: EntityKind,
    pub blob_hash: Option<BlobHash>,
    pub meta_json: String,
}
impl NewEntityInput {
    pub fn new(kind: EntityKind, meta_json: impl Into<String>) -> Self {
        Self {
            id: None,
            kind,
            blob_hash: None,
            meta_json: meta_json.into(),
        }
    }
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }
    pub fn with_blob_hash(mut self, hash: BlobHash) -> Self {
        self.blob_hash = Some(hash);
        self
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EntityVersionRecord {
    pub entity_id: String,
    pub version: i64,
    pub blob_hash: BlobHash,
    pub created_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntityRelationRecord {
    pub parent_id: String,
    pub child_id: String,
    pub rel_name: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeRecord {
    pub id: i64,
    pub name: String,
    pub created_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeEntryRecord {
    pub tree_id: i64,
    pub virtual_path: String,
    pub entity_id: Option<String>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTreeEntry {
    pub tree_id: i64,
    pub virtual_path: String,
    pub entity: Option<EntityRecord>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestClueInput {
    pub source_host: String,
    pub orig_path: String,
    pub mtime: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestClueRecord {
    pub version: Option<i64>,
    pub id: String,
    pub entity_id: String,
    pub source_host: String,
    pub orig_path: String,
    pub mtime: DateTime<Utc>,
    pub ingested_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirrorStateInput {
    pub source_id: String,
    pub rel_path: String,
    pub size: u64,
    pub mtime: DateTime<Utc>,
    pub blob_hash: BlobHash,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MirrorStateRecord {
    pub source_id: String,
    pub rel_path: String,
    pub size: u64,
    pub mtime: DateTime<Utc>,
    pub blob_hash: BlobHash,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestBatchItem {
    pub tree_name: String,
    pub virtual_path: String,
    pub kind: EntityKind,
    pub blob_hash: Option<BlobHash>,
    pub blob_size: Option<u64>,
    pub meta_json: String,
    pub source_id: Option<String>,
    pub rel_path: Option<String>,
    pub clue: Option<IngestClueInput>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestBatchResult {
    pub blobs_created: usize,
    pub blobs_existing: usize,
    pub entities_created: usize,
    pub entities_updated: usize,
    pub versions_appended: usize,
    pub clues_recorded: usize,
    pub mirror_states_updated: usize,
    pub affected_trees: BTreeSet<String>,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrphanGcReport {
    pub total_orphans: usize,
    pub eligible_orphans: usize,
    pub pruned_entities: usize,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AiSemanticInput {
    pub entity_id: String,
    pub description: Option<String>,
    pub tags_json: Option<String>,
    pub status: AiSemanticStatus,
    pub model: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AiSemanticRecord {
    pub entity_id: String,
    pub description: Option<String>,
    pub tags_json: Option<String>,
    pub status: AiSemanticStatus,
    pub model: Option<String>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SemanticSearchResult {
    pub limit: usize,
    pub results: Vec<AiSemanticRecord>,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AiSemanticEmbeddingRecord {
    pub entity_id: String,
    pub model: String,
    pub dim: usize,
    pub embedding: Vec<f32>,
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, PartialEq)]
pub struct VectorSearchHit {
    pub entity_id: String,
    pub description: Option<String>,
    pub tags_json: Option<String>,
    pub status: Option<AiSemanticStatus>,
    pub model: Option<String>,
    pub embedding_model: String,
    pub score: f32,
}
#[derive(Debug, Clone, PartialEq)]
pub struct VectorSearchResult {
    pub limit: usize,
    pub results: Vec<VectorSearchHit>,
}
