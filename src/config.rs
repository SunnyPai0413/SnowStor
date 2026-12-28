//! 运行时配置加载与防呆校验（优先级：`CLI > SNOWSTOR_* 环境变量 > TOML > 默认值`）。
//! - 管什么：解析 `snowstor.toml`，用 `deny_unknown_fields` 拦住拼错字段，并在启动前校验目录不重叠、时长不溢出。
//! - 会改哪里：纯内存读取配置与 `canonicalize` 查路径，绝不往硬盘或 SQLite 写任何东西。
//! - 防什么坑：漏写 `mode` 默认是安全的只读 `mirror`，绝不静默变成会删原文件的 `dropzone`。
use crate::model::{validate_source_id, validate_tree_name, MAX_DURATION_SECS};
use anyhow::{anyhow, ensure, Result};
use serde::Deserialize;
use std::collections::HashSet;
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};
pub const DEFAULT_ORPHAN_GRACE_SECS: u64 = 7 * 24 * 60 * 60;
pub const DEFAULT_STAGING_GRACE_SECS: u64 = 7 * 24 * 60 * 60;
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PathsConfig {
    pub data_root: PathBuf,
    pub sqlite_path: PathBuf,
}
impl Default for PathsConfig {
    fn default() -> Self {
        Self {
            data_root: "./snowstor-data".into(),
            sqlite_path: PathBuf::new(),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GcConfig {
    pub enabled: bool,
    pub orphan_grace_secs: u64,
    pub staging_grace_secs: u64,
}
impl Default for GcConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            orphan_grace_secs: DEFAULT_ORPHAN_GRACE_SECS,
            staging_grace_secs: DEFAULT_STAGING_GRACE_SECS,
        }
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AiConfig {
    pub embedding_dim: Option<usize>,
}
/// 数据源模式：默认是只读不删源的 `Mirror`，必须显式写 `mode = "dropzone"` 才允许入库后删源文件。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceMode {
    #[default]
    Mirror,
    Dropzone,
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SourceConfig {
    pub id: String,
    pub mode: SourceMode,
    pub tree: String,
    pub path: PathBuf,
    pub source_host: String,
    pub cooldown_secs: u64,
    pub batch_max_files: u64,
    pub batch_max_bytes: u64,
}
impl Default for SourceConfig {
    fn default() -> Self {
        Self {
            id: String::new(),
            mode: SourceMode::Mirror,
            tree: String::new(),
            path: PathBuf::new(),
            source_host: "local".into(),
            cooldown_secs: 10,
            batch_max_files: 500,
            batch_max_bytes: 128 * 1024 * 1024,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct IngestConfig {
    pub poll_interval_secs: u64,
}
impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            poll_interval_secs: 5,
        }
    }
}
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AppConfig {
    pub paths: PathsConfig,
    pub gc: GcConfig,
    pub ingest: IngestConfig,
    pub sources: Vec<SourceConfig>,
    pub ai: AiConfig,
}
impl AppConfig {
    pub fn load_raw(path: Option<&Path>) -> Result<Self> {
        let Some(config_path) = path.filter(|p| !p.as_os_str().is_empty()) else {
            return Ok(Self::default());
        };
        let raw_toml = std::fs::read_to_string(config_path)
            .map_err(|err| anyhow!("failed to read config {}: {err}", config_path.display()))?;
        toml::from_str(&raw_toml)
            .map_err(|err| anyhow!("failed to parse config {}: {err}", config_path.display()))
    }
    pub fn finalize(mut self) -> Result<Self> {
        if self.paths.sqlite_path.as_os_str().is_empty() {
            self.paths.sqlite_path = self.paths.data_root.join("snowstor.sqlite");
        }
        if let Ok(raw) = std::env::var("SNOWSTOR_POLL_INTERVAL_SECS") {
            self.ingest.poll_interval_secs = raw
                .trim()
                .parse()
                .map_err(|_| anyhow!("invalid SNOWSTOR_POLL_INTERVAL_SECS: {raw:?}"))?;
        }
        self.validate()?;
        Ok(self)
    }
    /// 启动前全量配置校验：检查路径非空、宽限期/轮询间隔在安全范围内（防 chrono 溢出 panic），
    /// 并禁止任意源目录互相套娃或与 `data_root`/`blobs`/`staging`/`views`/`sqlite_path`（含 `-wal`/`-shm`）重叠。
    pub fn validate(&self) -> Result<()> {
        let data_root = self.paths.data_root.as_os_str();
        let sqlite = self.paths.sqlite_path.as_os_str();
        ensure!(!data_root.is_empty(), "paths.data_root must not be empty");
        ensure!(!sqlite.is_empty(), "paths.sqlite_path must not be empty");
        let poll = self.ingest.poll_interval_secs;
        ensure!(
            (1..=MAX_DURATION_SECS).contains(&poll),
            "ingest.poll_interval_secs must be between 1 and {MAX_DURATION_SECS} (got {poll})"
        );
        let orphan = self.gc.orphan_grace_secs;
        ensure!(
            orphan <= MAX_DURATION_SECS,
            "gc.orphan_grace_secs must be <= {MAX_DURATION_SECS} (got {orphan})"
        );
        let staging = self.gc.staging_grace_secs;
        ensure!(
            staging <= MAX_DURATION_SECS,
            "gc.staging_grace_secs must be <= {MAX_DURATION_SECS} (got {staging})"
        );
        if let Some(dim) = self.ai.embedding_dim {
            ensure!(dim >= 1, "ai.embedding_dim must be >= 1 (got {dim})");
        }
        let root = normalize_path_for_overlap(&self.paths.data_root)?;
        let sqlite_path = normalize_path_for_overlap(&self.paths.sqlite_path)?;
        let wal = append_os_suffix(&sqlite_path, "-wal");
        let shm = append_os_suffix(&sqlite_path, "-shm");
        let mut managed = vec![("paths.data_root", root.clone())];
        for (label, path) in [
            ("paths.data_root/blobs", root.join("blobs")),
            ("paths.data_root/staging", root.join("staging")),
            ("paths.data_root/views", root.join("views")),
            ("paths.sqlite_path", sqlite_path.clone()),
            ("paths.sqlite_path -wal", wal),
            ("paths.sqlite_path -shm", shm),
        ] {
            managed.push((label, normalize_path_for_overlap(&path)?));
        }
        let mut seen_ids = HashSet::new();
        let mut normalized_sources: Vec<(&str, PathBuf)> = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            let id = &source.id;
            validate_source_id(id)?;
            ensure!(seen_ids.insert(id.as_str()), "duplicate source id {id:?}");
            validate_tree_name(&source.tree)?;
            let path_empty = source.path.as_os_str().is_empty();
            ensure!(!path_empty, "source {id:?} path must not be empty");
            let cooldown = source.cooldown_secs;
            ensure!(
                cooldown <= MAX_DURATION_SECS,
                "source {id:?} cooldown_secs must be <= {MAX_DURATION_SECS} (got {cooldown})"
            );
            let files_ok = source.batch_max_files >= 1;
            ensure!(files_ok, "source {id:?} batch_max_files must be >= 1");
            let bytes_ok = source.batch_max_bytes >= 1;
            ensure!(bytes_ok, "source {id:?} batch_max_bytes must be >= 1");
            let normalized = normalize_path_for_overlap(&source.path)?;
            for (other_id, other) in &normalized_sources {
                ensure!(
                    !paths_overlap(&normalized, other),
                    "source {id:?} path {} overlaps source {other_id:?} path {}",
                    source.path.display(),
                    other.display()
                );
            }
            for (label, managed_path) in &managed {
                ensure!(
                    !paths_overlap(&normalized, managed_path),
                    "source {id:?} path {} overlaps managed path {label} ({})",
                    source.path.display(),
                    managed_path.display()
                );
            }
            normalized_sources.push((id.as_str(), normalized));
        }
        Ok(())
    }
}
/// 规范化路径用于重叠检测：先转绝对路径，对最长已存在前缀调用 `canonicalize` 展开软链，再词法折叠尚未创建的尾部 `.`/`..`。
fn normalize_path_for_overlap(path: &Path) -> Result<PathBuf> {
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let components: Vec<Component<'_>> = absolute.components().collect();
    for split in (0..=components.len()).rev() {
        let prefix: PathBuf = components[..split].iter().collect();
        let Ok(mut normalized) = std::fs::canonicalize(&prefix) else {
            continue;
        };
        for component in &components[split..] {
            match component {
                Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
                Component::ParentDir => {
                    normalized.pop();
                }
                Component::Normal(part) => normalized.push(part),
            }
        }
        return Ok(normalized);
    }
    let path = path.display();
    Err(anyhow!(
        "failed to normalize path {path}: no existing ancestor"
    ))
}
fn append_os_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut raw = OsString::from(path.as_os_str());
    raw.push(suffix);
    PathBuf::from(raw)
}
fn paths_overlap(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b) || b.starts_with(a)
}
#[cfg(test)]
mod tests {
    use super::*;
    fn src_toml(id: &str, path: &str) -> String {
        format!("[[sources]]\nid = \"{id}\"\ntree = \"files\"\npath = \"{path}\"\n")
    }
    fn base(sources: &str, poll: u64) -> AppConfig {
        let mut config: AppConfig = toml::from_str(sources).unwrap();
        config.paths.data_root = "snowstor-test-overlap-data".into();
        config.ingest.poll_interval_secs = poll;
        config
    }
    #[test]
    fn defaults_use_safe_mirror_mode() {
        assert_eq!(SourceMode::default(), SourceMode::Mirror);
        assert_eq!(SourceConfig::default().mode, SourceMode::Mirror);
        let parsed: AppConfig = toml::from_str("").unwrap();
        assert_eq!(parsed.sources.len(), 0);
        let text = src_toml("src-a", "snowstor-test-default-src");
        let parsed: AppConfig = toml::from_str(&text).unwrap();
        assert_eq!(parsed.sources[0].mode, SourceMode::Mirror);
        assert!(parsed.finalize().is_ok());
    }
    #[test]
    fn rejects_unknown_fields_and_removed_sqlite_vec() {
        assert!(toml::from_str::<AppConfig>("unknown_field = 1").is_err());
        assert!(toml::from_str::<PathsConfig>("bogus = true").is_err());
        assert!(toml::from_str::<AiConfig>("sqlite_vec_path = \"vec\"").is_err());
        assert!(toml::from_str::<AiConfig>("embedding_dim = 384").is_ok());
    }
    #[test]
    fn rejects_overlapping_source_paths_and_long_durations() {
        // Same path as data_root and nested inside managed blobs dir.
        let config = base(&src_toml("src-a", "snowstor-test-overlap-data"), 5);
        assert!(config.finalize().is_err());
        let config = base(
            &src_toml("src-a", "snowstor-test-overlap-data/blobs/inner"),
            5,
        );
        assert!(config.finalize().is_err());
        // Two sources overlapping each other.
        let nested = format!(
            "{}{}",
            src_toml("src-a", "snowstor-test-src-a"),
            src_toml("src-b", "snowstor-test-src-a/nested")
        );
        let config = base(&nested, 5);
        assert!(config.finalize().is_err());
        // Duration overflow guard.
        let config = base("", MAX_DURATION_SECS + 1);
        assert!(config.finalize().is_err());
        let mut config = base("", 5);
        config.gc.orphan_grace_secs = MAX_DURATION_SECS + 1;
        assert!(config.finalize().is_err());
    }
}
