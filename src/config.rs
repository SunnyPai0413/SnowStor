//! Runtime configuration: CLI > env > TOML > defaults.
use std::collections::HashSet;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, ensure, Result};
use serde::Deserialize;

use crate::model::validate_tree_name;

pub const DEFAULT_ORPHAN_GRACE_SECS: u64 = 7 * 24 * 60 * 60;
pub const DEFAULT_STAGING_GRACE_SECS: u64 = 7 * 24 * 60 * 60;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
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

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct AiConfig {
    pub sqlite_vec_path: Option<PathBuf>,
    pub embedding_dim: Option<usize>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceMode {
    #[default]
    Dropzone,
    Mirror,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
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
            mode: SourceMode::Dropzone,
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
#[serde(default)]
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
#[serde(default)]
pub struct AppConfig {
    pub paths: PathsConfig,
    pub gc: GcConfig,
    pub ingest: IngestConfig,
    pub sources: Vec<SourceConfig>,
    pub ai: AiConfig,
}

impl AppConfig {
    pub fn load_raw(path: Option<&Path>) -> Result<Self> {
        match path.filter(|candidate| !candidate.as_os_str().is_empty()) {
            Some(config_path) => {
                let raw_toml = std::fs::read_to_string(config_path).map_err(|err| {
                    anyhow!("failed to read config {}: {err}", config_path.display())
                })?;
                toml::from_str(&raw_toml).map_err(|err| {
                    anyhow!("failed to parse config {}: {err}", config_path.display())
                })
            }
            None => Ok(Self::default()),
        }
    }

    pub fn finalize(mut self) -> Result<Self> {
        if self.paths.sqlite_path.as_os_str().is_empty() {
            self.paths.sqlite_path = self.paths.data_root.join("snowstor.sqlite");
        }
        if let Ok(raw_interval) = std::env::var("SNOWSTOR_POLL_INTERVAL_SECS") {
            self.ingest.poll_interval_secs = raw_interval
                .trim()
                .parse()
                .map_err(|_| anyhow!("invalid SNOWSTOR_POLL_INTERVAL_SECS: {raw_interval:?}"))?;
        }
        self.ai.sqlite_vec_path = self
            .ai
            .sqlite_vec_path
            .filter(|path| !path.as_os_str().is_empty());
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.paths.data_root.as_os_str().is_empty()
                && !self.paths.sqlite_path.as_os_str().is_empty()
                && self.ingest.poll_interval_secs >= 1,
            "invalid paths or poll interval"
        );
        if let Some(dim) = self.ai.embedding_dim {
            ensure!(dim >= 1, "invalid ai.embedding_dim: must be >= 1");
        }
        let mut seen_ids = HashSet::new();
        for source in &self.sources {
            let bytes = source.id.as_bytes();
            let valid_id = !bytes.is_empty()
                && bytes.len() <= 64
                && bytes[0].is_ascii_alphanumeric()
                && bytes[1..]
                    .iter()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
            ensure!(
                valid_id && seen_ids.insert(source.id.as_str()),
                "invalid or duplicate source id {:?}",
                source.id
            );
            ensure!(
                !source.path.as_os_str().is_empty()
                    && source.batch_max_files >= 1
                    && source.batch_max_bytes >= 1,
                "invalid source {}",
                source.id
            );
            validate_tree_name(&source.tree)?;
        }
        Ok(())
    }
}
