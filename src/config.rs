//! Runtime configuration: CLI > env > TOML > defaults.
use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};

use crate::model::validate_tree_name;

pub const DEFAULT_DATA_ROOT: &str = "./snowstor-data";
pub const DEFAULT_SQLITE_FILE: &str = "snowstor.sqlite";
pub const DEFAULT_ORPHAN_GRACE_SECS: u64 = 7 * 24 * 60 * 60;
pub const DEFAULT_STAGING_GRACE_SECS: u64 = 7 * 24 * 60 * 60;
pub const DEFAULT_SOURCE_HOST: &str = "local";
pub const DEFAULT_COOLDOWN_SECS: u64 = 10;
pub const DEFAULT_BATCH_MAX_FILES: u64 = 500;
pub const DEFAULT_BATCH_MAX_BYTES: u64 = 128 * 1024 * 1024;
pub const DEFAULT_POLL_INTERVAL_SECS: u64 = 5;
pub const MAX_SOURCE_ID_LEN: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PathsConfig {
    pub data_root: PathBuf,
    pub sqlite_path: PathBuf,
}
impl Default for PathsConfig {
    fn default() -> Self {
        let data_root = PathBuf::from(DEFAULT_DATA_ROOT);
        let sqlite_path = data_root.join(DEFAULT_SQLITE_FILE);
        Self {
            data_root,
            sqlite_path,
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawPaths {
    data_root: Option<PathBuf>,
    sqlite_path: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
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

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AiConfig {
    pub sqlite_vec_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceMode {
    #[default]
    Dropzone,
    Mirror,
}
impl SourceMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dropzone => "dropzone",
            Self::Mirror => "mirror",
        }
    }
}
impl fmt::Display for SourceMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
impl FromStr for SourceMode {
    type Err = anyhow::Error;
    fn from_str(v: &str) -> Result<Self> {
        match v.trim().to_ascii_lowercase().as_str() {
            "dropzone" => Ok(Self::Dropzone),
            "mirror" => Ok(Self::Mirror),
            _ => bail!("invalid source mode {v:?}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceConfig {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub mode: SourceMode,
    #[serde(default)]
    pub tree: String,
    #[serde(default)]
    pub path: PathBuf,
    #[serde(default = "default_source_host")]
    pub source_host: String,
    #[serde(default = "default_cooldown_secs")]
    pub cooldown_secs: u64,
    #[serde(default = "default_batch_max_files")]
    pub batch_max_files: u64,
    #[serde(default = "default_batch_max_bytes")]
    pub batch_max_bytes: u64,
}
fn default_source_host() -> String {
    DEFAULT_SOURCE_HOST.to_string()
}
fn default_cooldown_secs() -> u64 {
    DEFAULT_COOLDOWN_SECS
}
fn default_batch_max_files() -> u64 {
    DEFAULT_BATCH_MAX_FILES
}
fn default_batch_max_bytes() -> u64 {
    DEFAULT_BATCH_MAX_BYTES
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct IngestConfig {
    pub poll_interval_secs: u64,
}
impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            poll_interval_secs: DEFAULT_POLL_INTERVAL_SECS,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AppConfig {
    pub paths: PathsConfig,
    pub gc: GcConfig,
    pub ingest: IngestConfig,
    pub sources: Vec<SourceConfig>,
    pub ai: AiConfig,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CliConfigOverrides {
    pub data_root: Option<PathBuf>,
    pub sqlite_path: Option<PathBuf>,
    pub orphan_grace_secs: Option<u64>,
    pub staging_grace_secs: Option<u64>,
    pub gc_enabled: Option<bool>,
    pub sqlite_vec_path: Option<PathBuf>,
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct RawApp {
    paths: RawPaths,
    gc: GcConfig,
    ingest: IngestConfig,
    sources: Vec<SourceConfig>,
    ai: AiConfig,
}

fn env_var(name: &str) -> Result<Option<String>> {
    match std::env::var(name) {
        Ok(v) => Ok(Some(v)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => bail!("configuration error: non-UTF-8 {name}"),
    }
}
fn env_parsed<T>(name: &str, parse: impl Fn(&str) -> Result<T>) -> Result<Option<T>> {
    match env_var(name)? {
        Some(v) => Ok(Some(parse(v.trim())?)),
        None => Ok(None),
    }
}
fn parse_bool(v: &str) -> Result<bool> {
    match v.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => bail!("configuration error: invalid boolean {v:?}"),
    }
}
fn parse_u64(v: &str) -> Result<u64> {
    v.trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("configuration error: invalid integer {v:?}"))
}
fn resolve<T>(
    cli: Option<T>,
    env: impl FnOnce() -> Result<Option<T>>,
    toml: Option<T>,
    default: T,
) -> Result<T> {
    if let Some(v) = cli {
        return Ok(v);
    }
    if let Some(v) = env()? {
        return Ok(v);
    }
    Ok(toml.unwrap_or(default))
}

impl AppConfig {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        Self::load_with_overrides(path, &CliConfigOverrides::default())
    }
    pub fn load_with_overrides(path: Option<&Path>, ov: &CliConfigOverrides) -> Result<Self> {
        let resolved = match path {
            Some(p) => Some(p.to_path_buf()),
            None => match env_var("SNOWSTOR_CONFIG")? {
                Some(v) if !v.is_empty() => Some(PathBuf::from(v)),
                _ => None,
            },
        };
        let raw: RawApp = match resolved {
            Some(p) => {
                let s = std::fs::read_to_string(&p)
                    .map_err(|e| anyhow::anyhow!("configuration error: {e}"))?;
                toml::from_str(&s).map_err(|e| anyhow::anyhow!("configuration error: {e}"))?
            }
            None => RawApp::default(),
        };
        let data_root = resolve(
            ov.data_root.clone(),
            || Ok(env_var("SNOWSTOR_DATA_ROOT")?.map(PathBuf::from)),
            raw.paths.data_root,
            PathBuf::from(DEFAULT_DATA_ROOT),
        )?;
        let sqlite_path = resolve(
            ov.sqlite_path.clone(),
            || Ok(env_var("SNOWSTOR_SQLITE_PATH")?.map(PathBuf::from)),
            raw.paths.sqlite_path,
            data_root.join(DEFAULT_SQLITE_FILE),
        )?;
        let gc_enabled = resolve(
            ov.gc_enabled,
            || env_parsed("SNOWSTOR_GC_ENABLED", parse_bool),
            Some(raw.gc.enabled),
            true,
        )?;
        let orphan = resolve(
            ov.orphan_grace_secs,
            || env_parsed("SNOWSTOR_ORPHAN_GRACE_SECS", parse_u64),
            Some(raw.gc.orphan_grace_secs),
            DEFAULT_ORPHAN_GRACE_SECS,
        )?;
        let staging = resolve(
            ov.staging_grace_secs,
            || env_parsed("SNOWSTOR_STAGING_GRACE_SECS", parse_u64),
            Some(raw.gc.staging_grace_secs),
            DEFAULT_STAGING_GRACE_SECS,
        )?;
        let poll = resolve(
            None::<u64>,
            || env_parsed("SNOWSTOR_POLL_INTERVAL_SECS", parse_u64),
            Some(raw.ingest.poll_interval_secs),
            DEFAULT_POLL_INTERVAL_SECS,
        )?;
        let vec_path = if let Some(v) = &ov.sqlite_vec_path {
            Some(v.clone())
        } else if let Some(v) = env_var("SNOWSTOR_SQLITE_VEC_PATH")? {
            (!v.is_empty()).then(|| PathBuf::from(v))
        } else {
            raw.ai.sqlite_vec_path.filter(|p| !p.as_os_str().is_empty())
        };
        let config = Self {
            paths: PathsConfig {
                data_root,
                sqlite_path,
            },
            gc: GcConfig {
                enabled: gc_enabled,
                orphan_grace_secs: orphan,
                staging_grace_secs: staging,
            },
            ingest: IngestConfig {
                poll_interval_secs: poll,
            },
            sources: raw.sources,
            ai: AiConfig {
                sqlite_vec_path: vec_path,
            },
        };
        config.validate()?;
        Ok(config)
    }
    pub fn validate(&self) -> Result<()> {
        if self.paths.data_root.as_os_str().is_empty()
            || self.paths.sqlite_path.as_os_str().is_empty()
            || self.ingest.poll_interval_secs < 1
        {
            bail!("configuration error: invalid paths or poll interval");
        }
        let mut seen = HashSet::new();
        for s in &self.sources {
            if !valid_source_id(&s.id) || !seen.insert(s.id.as_str()) {
                bail!(
                    "configuration error: invalid or duplicate source id {:?}",
                    s.id
                );
            }
            if s.path.as_os_str().is_empty() || s.batch_max_files < 1 || s.batch_max_bytes < 1 {
                bail!("configuration error: invalid source {}", s.id);
            }
            validate_tree_name(&s.tree)?;
        }
        Ok(())
    }
}

fn valid_source_id(id: &str) -> bool {
    let b = id.as_bytes();
    !b.is_empty()
        && b.len() <= MAX_SOURCE_ID_LEN
        && b[0].is_ascii_alphanumeric()
        && b[1..]
            .iter()
            .all(|x| x.is_ascii_alphanumeric() || matches!(x, b'.' | b'_' | b'-'))
}
