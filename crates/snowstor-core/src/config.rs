//! Runtime configuration loaded from defaults, TOML, environment variables,
//! and non-sensitive CLI overrides.
//!
//! Precedence for non-sensitive fields is `CLI > env > TOML > default`.
//! SnowStor is a purely local ingestion engine: there are no credentials,
//! network API endpoints, or node roles in the configuration model.

use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize};

use crate::error::{CoreError, CoreResult};
use crate::path::validate_tree_name;

/// Default plain HTTP bind address (`127.0.0.1:8080`).
pub const DEFAULT_HTTP_BIND: &str = "127.0.0.1:8080";
/// Default data root (`./snowstor-data`).
pub const DEFAULT_DATA_ROOT: &str = "./snowstor-data";
/// Default SQLite file name inside the data root (`snowstor.sqlite`).
pub const DEFAULT_SQLITE_FILE: &str = "snowstor.sqlite";
/// Default orphan entity grace period: 7 days in seconds.
pub const DEFAULT_ORPHAN_GRACE_SECS: u64 = 7 * 24 * 60 * 60;
/// Default staging upload grace period: 7 days in seconds.
pub const DEFAULT_STAGING_GRACE_SECS: u64 = 7 * 24 * 60 * 60;
/// Default `source_host` recorded in ingest clues.
pub const DEFAULT_SOURCE_HOST: &str = "local";
/// Default dropzone cooldown before a file is considered stable: 10 seconds.
pub const DEFAULT_COOLDOWN_SECS: u64 = 10;
/// Default maximum number of files ingested per batch.
pub const DEFAULT_BATCH_MAX_FILES: u64 = 500;
/// Default maximum number of bytes ingested per batch (128 MiB).
pub const DEFAULT_BATCH_MAX_BYTES: u64 = 128 * 1024 * 1024;
/// Default `snow watch` polling interval: 5 seconds.
pub const DEFAULT_POLL_INTERVAL_SECS: u64 = 5;
/// Maximum length of a source identifier in bytes/characters.
pub const MAX_SOURCE_ID_LEN: usize = 64;

/// Plain HTTP listener configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// Plain HTTP bind address (default `127.0.0.1:8080`).
    pub http_bind: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_bind: DEFAULT_HTTP_BIND.to_string(),
        }
    }
}

/// Data root and authoritative SQLite database paths.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PathsConfig {
    /// Root directory holding `blobs/`, `staging/`, and the DB.
    pub data_root: PathBuf,
    /// Authoritative SQLite database path.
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

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawPathsConfig {
    data_root: Option<PathBuf>,
    sqlite_path: Option<PathBuf>,
}

impl<'de> Deserialize<'de> for PathsConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = RawPathsConfig::deserialize(deserializer)?;
        let data_root = raw
            .data_root
            .unwrap_or_else(|| PathBuf::from(DEFAULT_DATA_ROOT));
        let sqlite_path = raw
            .sqlite_path
            .unwrap_or_else(|| data_root.join(DEFAULT_SQLITE_FILE));
        Ok(Self {
            data_root,
            sqlite_path,
        })
    }
}

/// Garbage-collection configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GcConfig {
    /// Whether GC is enabled on this node.
    pub enabled: bool,
    /// Grace period before orphan entities may be pruned.
    pub orphan_grace_secs: u64,
    /// Grace period protecting active staging uploads from blob GC.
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

/// AI semantic search configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AiConfig {
    /// Optional path to an external `sqlite-vec` loadable extension.
    pub sqlite_vec_path: Option<PathBuf>,
}

/// How a local directory source is consumed by the ingester.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceMode {
    /// Syncthing `Send & Receive` dropzone: files are deleted after a
    /// successful SQLite commit.
    Dropzone,
    /// Syncthing `Receive Only` mirror: source files are never modified or
    /// deleted.
    Mirror,
}

impl Default for SourceMode {
    fn default() -> Self {
        Self::Dropzone
    }
}

impl SourceMode {
    /// Return the lowercase mode name used in configuration.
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
    type Err = CoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "dropzone" => Ok(Self::Dropzone),
            "mirror" => Ok(Self::Mirror),
            _ => Err(CoreError::Config),
        }
    }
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

/// A local directory source (dropzone or mirror) configured via `[[sources]]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceConfig {
    /// Unique source identifier matching `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`.
    pub id: String,
    /// Dropzone or mirror consumption mode.
    pub mode: SourceMode,
    /// Target read-only tree name for ingested entries.
    pub tree: String,
    /// Local filesystem directory to scan.
    pub path: PathBuf,
    /// Host label recorded in `ingest_clues.source_host` (default `local`).
    #[serde(default = "default_source_host")]
    pub source_host: String,
    /// Dropzone stability cooldown in seconds (default 10; may be 0).
    #[serde(default = "default_cooldown_secs")]
    pub cooldown_secs: u64,
    /// Maximum files per ingestion batch (default 500).
    #[serde(default = "default_batch_max_files")]
    pub batch_max_files: u64,
    /// Maximum bytes per ingestion batch (default 128 MiB).
    #[serde(default = "default_batch_max_bytes")]
    pub batch_max_bytes: u64,
}

/// Local ingestion loop configuration (`[ingest]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct IngestConfig {
    /// `snow watch` polling interval in seconds (default 5).
    pub poll_interval_secs: u64,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            poll_interval_secs: DEFAULT_POLL_INTERVAL_SECS,
        }
    }
}

/// Top-level SnowStor application configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppConfig {
    /// Plain HTTP listener configuration.
    pub server: ServerConfig,
    /// Data root and SQLite database paths.
    pub paths: PathsConfig,
    /// GC configuration.
    pub gc: GcConfig,
    /// Local ingestion loop configuration.
    pub ingest: IngestConfig,
    /// Local directory sources in configuration order.
    pub sources: Vec<SourceConfig>,
    /// AI semantic search configuration.
    pub ai: AiConfig,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            paths: PathsConfig::default(),
            gc: GcConfig::default(),
            ingest: IngestConfig::default(),
            sources: Vec::new(),
            ai: AiConfig::default(),
        }
    }
}

/// Non-sensitive CLI flag overrides applied after TOML and environment
/// variables.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CliConfigOverrides {
    /// Override `paths.data_root`.
    pub data_root: Option<PathBuf>,
    /// Override `paths.sqlite_path`.
    pub sqlite_path: Option<PathBuf>,
    /// Override `server.http_bind`.
    pub http_bind: Option<String>,
    /// Override `gc.orphan_grace_secs`.
    pub orphan_grace_secs: Option<u64>,
    /// Override `gc.staging_grace_secs`.
    pub staging_grace_secs: Option<u64>,
    /// Override `gc.enabled`.
    pub gc_enabled: Option<bool>,
    /// Override `ai.sqlite_vec_path`.
    pub sqlite_vec_path: Option<PathBuf>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawAppConfig {
    server: RawServerConfig,
    paths: RawPathsConfig,
    gc: RawGcConfig,
    ingest: RawIngestConfig,
    sources: Vec<RawSourceConfig>,
    ai: RawAiConfig,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawServerConfig {
    http_bind: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawGcConfig {
    enabled: Option<bool>,
    orphan_grace_secs: Option<u64>,
    staging_grace_secs: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawIngestConfig {
    poll_interval_secs: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawSourceConfig {
    id: Option<String>,
    mode: Option<SourceMode>,
    tree: Option<String>,
    path: Option<PathBuf>,
    source_host: Option<String>,
    cooldown_secs: Option<u64>,
    batch_max_files: Option<u64>,
    batch_max_bytes: Option<u64>,
}

impl RawSourceConfig {
    fn into_source(self) -> SourceConfig {
        SourceConfig {
            id: self.id.unwrap_or_default(),
            mode: self.mode.unwrap_or_default(),
            tree: self.tree.unwrap_or_default(),
            path: self.path.unwrap_or_default(),
            source_host: self
                .source_host
                .unwrap_or_else(|| DEFAULT_SOURCE_HOST.to_string()),
            cooldown_secs: self.cooldown_secs.unwrap_or(DEFAULT_COOLDOWN_SECS),
            batch_max_files: self.batch_max_files.unwrap_or(DEFAULT_BATCH_MAX_FILES),
            batch_max_bytes: self.batch_max_bytes.unwrap_or(DEFAULT_BATCH_MAX_BYTES),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawAiConfig {
    sqlite_vec_path: Option<PathBuf>,
}

impl AppConfig {
    /// Load configuration from an optional TOML file path and `SNOWSTOR_*`
    /// environment variables.
    ///
    /// When `config_path` is `None`, `SNOWSTOR_CONFIG` (if non-empty) selects
    /// the TOML file. Precedence is `env > TOML > default`.
    pub fn load(config_path: Option<&Path>) -> CoreResult<Self> {
        Self::load_with_overrides(config_path, &CliConfigOverrides::default())
    }

    /// Load configuration applying defaults, TOML, environment variables, and
    /// non-sensitive CLI overrides in `CLI > env > TOML > default` order.
    pub fn load_with_overrides(
        config_path: Option<&Path>,
        overrides: &CliConfigOverrides,
    ) -> CoreResult<Self> {
        let resolved_path = match config_path {
            Some(path) => Some(path.to_path_buf()),
            None => match env_var("SNOWSTOR_CONFIG")? {
                Some(value) if !value.is_empty() => Some(PathBuf::from(value)),
                _ => None,
            },
        };

        let raw = match resolved_path {
            Some(path) => {
                let contents = std::fs::read_to_string(&path).map_err(|_| CoreError::Config)?;
                toml::from_str::<RawAppConfig>(&contents).map_err(|_| CoreError::Config)?
            }
            None => RawAppConfig::default(),
        };

        let config = Self::merge(raw, overrides)?;
        config.validate()?;
        Ok(config)
    }

    fn merge(raw: RawAppConfig, overrides: &CliConfigOverrides) -> CoreResult<Self> {
        let http_bind = resolve_string(
            overrides.http_bind.as_ref(),
            "SNOWSTOR_HTTP_BIND",
            raw.server.http_bind,
            || DEFAULT_HTTP_BIND.to_string(),
        )?;

        let data_root = if let Some(value) = &overrides.data_root {
            value.clone()
        } else if let Some(value) = env_var("SNOWSTOR_DATA_ROOT")? {
            PathBuf::from(value)
        } else {
            raw.paths
                .data_root
                .unwrap_or_else(|| PathBuf::from(DEFAULT_DATA_ROOT))
        };

        let sqlite_path = if let Some(value) = &overrides.sqlite_path {
            value.clone()
        } else if let Some(value) = env_var("SNOWSTOR_SQLITE_PATH")? {
            PathBuf::from(value)
        } else {
            raw.paths
                .sqlite_path
                .unwrap_or_else(|| data_root.join(DEFAULT_SQLITE_FILE))
        };

        let gc_enabled = resolve_parsed(
            overrides.gc_enabled,
            "SNOWSTOR_GC_ENABLED",
            raw.gc.enabled,
            true,
            parse_bool,
        )?;
        let orphan_grace_secs = resolve_parsed(
            overrides.orphan_grace_secs,
            "SNOWSTOR_ORPHAN_GRACE_SECS",
            raw.gc.orphan_grace_secs,
            DEFAULT_ORPHAN_GRACE_SECS,
            parse_u64,
        )?;
        let staging_grace_secs = resolve_parsed(
            overrides.staging_grace_secs,
            "SNOWSTOR_STAGING_GRACE_SECS",
            raw.gc.staging_grace_secs,
            DEFAULT_STAGING_GRACE_SECS,
            parse_u64,
        )?;

        let poll_interval_secs = resolve_parsed(
            None::<u64>,
            "SNOWSTOR_POLL_INTERVAL_SECS",
            raw.ingest.poll_interval_secs,
            DEFAULT_POLL_INTERVAL_SECS,
            parse_u64,
        )?;

        let sqlite_vec_path = if let Some(value) = &overrides.sqlite_vec_path {
            Some(value.clone())
        } else if let Some(value) = env_var("SNOWSTOR_SQLITE_VEC_PATH")? {
            if value.is_empty() {
                None
            } else {
                Some(PathBuf::from(value))
            }
        } else {
            raw.ai
                .sqlite_vec_path
                .filter(|path| !path.as_os_str().is_empty())
        };

        let sources = raw
            .sources
            .into_iter()
            .map(RawSourceConfig::into_source)
            .collect();

        Ok(Self {
            server: ServerConfig { http_bind },
            paths: PathsConfig {
                data_root,
                sqlite_path,
            },
            gc: GcConfig {
                enabled: gc_enabled,
                orphan_grace_secs,
                staging_grace_secs,
            },
            ingest: IngestConfig { poll_interval_secs },
            sources,
            ai: AiConfig { sqlite_vec_path },
        })
    }

    /// Validate structural configuration invariants.
    pub fn validate(&self) -> CoreResult<()> {
        if self.server.http_bind.trim().is_empty() {
            return Err(CoreError::Config);
        }
        if self.paths.data_root.as_os_str().is_empty() {
            return Err(CoreError::Config);
        }
        if self.paths.sqlite_path.as_os_str().is_empty() {
            return Err(CoreError::Config);
        }
        if self.ingest.poll_interval_secs < 1 {
            return Err(CoreError::Config);
        }

        let mut seen_ids = HashSet::new();
        for source in &self.sources {
            if !validate_source_id(&source.id) {
                return Err(CoreError::Config);
            }
            if !seen_ids.insert(source.id.as_str()) {
                return Err(CoreError::Config);
            }
            if source.path.as_os_str().is_empty() {
                return Err(CoreError::Config);
            }
            validate_tree_name(&source.tree)?;
            if source.batch_max_files < 1 {
                return Err(CoreError::Config);
            }
            if source.batch_max_bytes < 1 {
                return Err(CoreError::Config);
            }
        }
        Ok(())
    }
}

/// Validate a source identifier against `^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`.
fn validate_source_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_SOURCE_ID_LEN {
        return false;
    }
    let first = bytes[0];
    if !first.is_ascii_alphanumeric() {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn resolve_string(
    cli: Option<&String>,
    env_name: &str,
    toml: Option<String>,
    default: impl FnOnce() -> String,
) -> CoreResult<String> {
    if let Some(value) = cli {
        return Ok(value.clone());
    }
    if let Some(value) = env_var(env_name)? {
        return Ok(value);
    }
    Ok(toml.unwrap_or_else(default))
}

fn resolve_parsed<T, F>(
    cli: Option<T>,
    env_name: &str,
    toml: Option<T>,
    default: T,
    parse: F,
) -> CoreResult<T>
where
    F: FnOnce(&str) -> CoreResult<T>,
{
    if let Some(value) = cli {
        return Ok(value);
    }
    if let Some(raw) = env_var(env_name)? {
        return parse(raw.trim());
    }
    Ok(toml.unwrap_or(default))
}

fn parse_bool(value: &str) -> CoreResult<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(CoreError::Config),
    }
}

fn parse_u64(value: &str) -> CoreResult<u64> {
    value.trim().parse::<u64>().map_err(|_| CoreError::Config)
}

fn env_var(name: &str) -> CoreResult<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => Err(CoreError::Config),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    const ENV_NAMES: [&str; 9] = [
        "SNOWSTOR_CONFIG",
        "SNOWSTOR_DATA_ROOT",
        "SNOWSTOR_SQLITE_PATH",
        "SNOWSTOR_HTTP_BIND",
        "SNOWSTOR_ORPHAN_GRACE_SECS",
        "SNOWSTOR_STAGING_GRACE_SECS",
        "SNOWSTOR_GC_ENABLED",
        "SNOWSTOR_POLL_INTERVAL_SECS",
        "SNOWSTOR_SQLITE_VEC_PATH",
    ];

    fn clear_env() {
        for name in ENV_NAMES {
            std::env::remove_var(name);
        }
    }

    fn with_clean_env<T>(f: impl FnOnce() -> T) -> T {
        let _guard = ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        clear_env();
        let result = f();
        clear_env();
        result
    }

    fn write_config(dir: &tempfile::TempDir, contents: &str) -> PathBuf {
        let path = dir.path().join("snowstor.toml");
        std::fs::write(&path, contents).unwrap();
        path
    }

    fn sample_source(id: &str) -> SourceConfig {
        SourceConfig {
            id: id.to_string(),
            mode: SourceMode::Dropzone,
            tree: "main".to_string(),
            path: PathBuf::from("/srv/dropzone"),
            source_host: DEFAULT_SOURCE_HOST.to_string(),
            cooldown_secs: DEFAULT_COOLDOWN_SECS,
            batch_max_files: DEFAULT_BATCH_MAX_FILES,
            batch_max_bytes: DEFAULT_BATCH_MAX_BYTES,
        }
    }

    #[test]
    fn defaults_match_specification() {
        with_clean_env(|| {
            let config = AppConfig::load(None).unwrap();
            assert_eq!(config, AppConfig::default());
            assert_eq!(config.server.http_bind, "127.0.0.1:8080");
            assert_eq!(config.paths.data_root, PathBuf::from("./snowstor-data"));
            assert_eq!(
                config.paths.sqlite_path,
                PathBuf::from("./snowstor-data/snowstor.sqlite")
            );
            assert!(config.gc.enabled);
            assert_eq!(config.gc.orphan_grace_secs, 604_800);
            assert_eq!(config.gc.staging_grace_secs, 604_800);
            assert_eq!(config.ingest.poll_interval_secs, 5);
            assert!(config.sources.is_empty());
            assert_eq!(config.ai.sqlite_vec_path, None);
            assert_eq!(config.validate(), Ok(()));

            assert_eq!(SourceMode::default(), SourceMode::Dropzone);
            assert_eq!(SourceMode::Dropzone.as_str(), "dropzone");
            assert_eq!(SourceMode::Mirror.as_str(), "mirror");
            assert_eq!("dropzone".parse::<SourceMode>().unwrap(), SourceMode::Dropzone);
            assert_eq!(" MIRROR ".parse::<SourceMode>().unwrap(), SourceMode::Mirror);
            assert_eq!("other".parse::<SourceMode>(), Err(CoreError::Config));
            assert_eq!(
                serde_json::to_string(&SourceMode::Dropzone).unwrap(),
                "\"dropzone\""
            );
            assert_eq!(
                serde_json::from_str::<SourceMode>("\"mirror\"").unwrap(),
                SourceMode::Mirror
            );
            assert!(serde_json::from_str::<SourceMode>("\"invalid\"").is_err());
        });
    }

    #[test]
    fn loads_toml_and_derives_sqlite_path_from_data_root() {
        with_clean_env(|| {
            let dir = tempfile::tempdir().unwrap();
            let path = write_config(
                &dir,
                r#"
[server]
http_bind = "0.0.0.0:18080"

[paths]
data_root = "/srv/snowstor"

[gc]
enabled = false
orphan_grace_secs = 456
staging_grace_secs = 789

[ingest]
poll_interval_secs = 30

[[sources]]
id = "dropzone-main"
mode = "dropzone"
tree = "main"
path = "/srv/dropzone"
source_host = "az1"
cooldown_secs = 3
batch_max_files = 100
batch_max_bytes = 1048576

[[sources]]
id = "Mirror_2"
mode = "mirror"
tree = "photos"
path = "/srv/mirror"

[ai]
sqlite_vec_path = "/opt/sqlite-vec/vec0.so"
"#,
            );

            let config = AppConfig::load(Some(&path)).unwrap();
            assert_eq!(config.server.http_bind, "0.0.0.0:18080");
            assert_eq!(config.paths.data_root, PathBuf::from("/srv/snowstor"));
            assert_eq!(
                config.paths.sqlite_path,
                PathBuf::from("/srv/snowstor/snowstor.sqlite")
            );
            assert!(!config.gc.enabled);
            assert_eq!(config.gc.orphan_grace_secs, 456);
            assert_eq!(config.gc.staging_grace_secs, 789);
            assert_eq!(config.ingest.poll_interval_secs, 30);
            assert_eq!(
                config.ai.sqlite_vec_path,
                Some(PathBuf::from("/opt/sqlite-vec/vec0.so"))
            );

            assert_eq!(config.sources.len(), 2);
            assert_eq!(
                config.sources[0],
                SourceConfig {
                    id: "dropzone-main".to_string(),
                    mode: SourceMode::Dropzone,
                    tree: "main".to_string(),
                    path: PathBuf::from("/srv/dropzone"),
                    source_host: "az1".to_string(),
                    cooldown_secs: 3,
                    batch_max_files: 100,
                    batch_max_bytes: 1_048_576,
                }
            );
            assert_eq!(
                config.sources[1],
                SourceConfig {
                    id: "Mirror_2".to_string(),
                    mode: SourceMode::Mirror,
                    tree: "photos".to_string(),
                    path: PathBuf::from("/srv/mirror"),
                    source_host: "local".to_string(),
                    cooldown_secs: 10,
                    batch_max_files: 500,
                    batch_max_bytes: 134_217_728,
                }
            );

            // Partial TOML keeps defaults for omitted fields.
            let partial = write_config(
                &dir,
                r#"
[gc]
orphan_grace_secs = 42

[paths]
data_root = "/data/root"
"#,
            );
            let partial_config = AppConfig::load(Some(&partial)).unwrap();
            assert_eq!(partial_config.gc.orphan_grace_secs, 42);
            assert_eq!(partial_config.gc.staging_grace_secs, 604_800);
            assert!(partial_config.gc.enabled);
            assert_eq!(partial_config.paths.data_root, PathBuf::from("/data/root"));
            assert_eq!(
                partial_config.paths.sqlite_path,
                PathBuf::from("/data/root/snowstor.sqlite")
            );
            assert_eq!(partial_config.server.http_bind, "127.0.0.1:8080");
            assert_eq!(partial_config.ingest.poll_interval_secs, 5);
            assert!(partial_config.sources.is_empty());
            assert_eq!(partial_config.ai.sqlite_vec_path, None);
        });
    }

    #[test]
    fn source_without_mode_defaults_to_dropzone_and_validates() {
        with_clean_env(|| {
            let dir = tempfile::tempdir().unwrap();
            let path = write_config(
                &dir,
                r#"
[[sources]]
id = "s1"
tree = "main"
path = "/srv/dropzone"
"#,
            );
            let config = AppConfig::load(Some(&path)).unwrap();
            assert_eq!(config.sources.len(), 1);
            assert_eq!(config.sources[0].mode, SourceMode::Dropzone);
            assert_eq!(config.sources[0].source_host, "local");
            assert_eq!(config.sources[0].cooldown_secs, 10);
        });
    }

    #[test]
    fn explicit_sqlite_path_is_preserved() {
        with_clean_env(|| {
            let dir = tempfile::tempdir().unwrap();
            let path = write_config(
                &dir,
                r#"
[paths]
data_root = "/srv/data"
sqlite_path = "/nvme/meta/snowstor.sqlite"
"#,
            );
            let config = AppConfig::load(Some(&path)).unwrap();
            assert_eq!(config.paths.data_root, PathBuf::from("/srv/data"));
            assert_eq!(
                config.paths.sqlite_path,
                PathBuf::from("/nvme/meta/snowstor.sqlite")
            );
        });
    }

    #[test]
    fn env_overrides_toml_and_cli_overrides_env() {
        with_clean_env(|| {
            let dir = tempfile::tempdir().unwrap();
            let path = write_config(
                &dir,
                r#"
[server]
http_bind = "127.0.0.1:9000"

[paths]
data_root = "/toml/data"
sqlite_path = "/toml/db.sqlite"

[gc]
enabled = true
orphan_grace_secs = 20
staging_grace_secs = 30

[ingest]
poll_interval_secs = 15

[ai]
sqlite_vec_path = "/toml/vec.so"
"#,
            );

            std::env::set_var("SNOWSTOR_HTTP_BIND", "0.0.0.0:18080");
            std::env::set_var("SNOWSTOR_DATA_ROOT", "/env/data");
            std::env::set_var("SNOWSTOR_SQLITE_PATH", "/env/db.sqlite");
            std::env::set_var("SNOWSTOR_ORPHAN_GRACE_SECS", "200");
            std::env::set_var("SNOWSTOR_STAGING_GRACE_SECS", "300");
            std::env::set_var("SNOWSTOR_GC_ENABLED", "false");
            std::env::set_var("SNOWSTOR_POLL_INTERVAL_SECS", "45");
            std::env::set_var("SNOWSTOR_SQLITE_VEC_PATH", "/env/vec.so");

            let config = AppConfig::load(Some(&path)).unwrap();
            assert_eq!(config.server.http_bind, "0.0.0.0:18080");
            assert_eq!(config.paths.data_root, PathBuf::from("/env/data"));
            assert_eq!(config.paths.sqlite_path, PathBuf::from("/env/db.sqlite"));
            assert_eq!(config.gc.orphan_grace_secs, 200);
            assert_eq!(config.gc.staging_grace_secs, 300);
            assert!(!config.gc.enabled);
            assert_eq!(config.ingest.poll_interval_secs, 45);
            assert_eq!(
                config.ai.sqlite_vec_path,
                Some(PathBuf::from("/env/vec.so"))
            );

            let overrides = CliConfigOverrides {
                data_root: Some(PathBuf::from("/cli/data")),
                sqlite_path: Some(PathBuf::from("/cli/db.sqlite")),
                http_bind: Some("127.0.0.1:28080".to_string()),
                orphan_grace_secs: Some(222),
                staging_grace_secs: Some(333),
                gc_enabled: Some(true),
                sqlite_vec_path: Some(PathBuf::from("/cli/vec.so")),
            };
            let cli = AppConfig::load_with_overrides(Some(&path), &overrides).unwrap();
            assert_eq!(cli.server.http_bind, "127.0.0.1:28080");
            assert_eq!(cli.paths.data_root, PathBuf::from("/cli/data"));
            assert_eq!(cli.paths.sqlite_path, PathBuf::from("/cli/db.sqlite"));
            assert_eq!(cli.gc.orphan_grace_secs, 222);
            assert_eq!(cli.gc.staging_grace_secs, 333);
            assert!(cli.gc.enabled);
            assert_eq!(cli.ingest.poll_interval_secs, 45);
            assert_eq!(cli.ai.sqlite_vec_path, Some(PathBuf::from("/cli/vec.so")));
        });
    }

    #[test]
    fn data_root_env_derives_sqlite_path_when_not_explicit() {
        with_clean_env(|| {
            let dir = tempfile::tempdir().unwrap();
            let path = write_config(&dir, "[paths]\ndata_root = \"/toml/data\"\n");
            std::env::set_var("SNOWSTOR_DATA_ROOT", "/env/data");
            let config = AppConfig::load(Some(&path)).unwrap();
            assert_eq!(config.paths.data_root, PathBuf::from("/env/data"));
            assert_eq!(
                config.paths.sqlite_path,
                PathBuf::from("/env/data/snowstor.sqlite")
            );

            // An explicit TOML sqlite_path is not silently re-derived.
            let explicit = write_config(
                &dir,
                "[paths]\ndata_root = \"/toml/data\"\nsqlite_path = \"/toml/explicit.sqlite\"\n",
            );
            let config = AppConfig::load(Some(&explicit)).unwrap();
            assert_eq!(config.paths.data_root, PathBuf::from("/env/data"));
            assert_eq!(
                config.paths.sqlite_path,
                PathBuf::from("/toml/explicit.sqlite")
            );
        });
    }

    #[test]
    fn snowstor_config_env_selects_toml_file() {
        with_clean_env(|| {
            let dir = tempfile::tempdir().unwrap();
            let path = write_config(&dir, "[server]\nhttp_bind = \"127.0.0.1:9091\"\n");
            std::env::set_var("SNOWSTOR_CONFIG", &path);
            let config = AppConfig::load(None).unwrap();
            assert_eq!(config.server.http_bind, "127.0.0.1:9091");

            // An explicit config path wins over SNOWSTOR_CONFIG.
            let other_path = dir.path().join("other.toml");
            std::fs::write(&other_path, "[server]\nhttp_bind = \"127.0.0.1:9092\"\n").unwrap();
            let explicit = AppConfig::load(Some(&other_path)).unwrap();
            assert_eq!(explicit.server.http_bind, "127.0.0.1:9092");
        });
    }

    #[test]
    fn invalid_env_values_are_config_errors() {
        with_clean_env(|| {
            for (name, value) in [
                ("SNOWSTOR_ORPHAN_GRACE_SECS", "-1"),
                ("SNOWSTOR_STAGING_GRACE_SECS", "1.5"),
                ("SNOWSTOR_GC_ENABLED", "sometimes"),
                ("SNOWSTOR_POLL_INTERVAL_SECS", "not-a-number"),
            ] {
                clear_env();
                std::env::set_var(name, value);
                assert_eq!(
                    AppConfig::load(None),
                    Err(CoreError::Config),
                    "expected config error for {name}={value}"
                );
            }
            clear_env();
        });
    }

    #[test]
    fn invalid_env_for_cli_overridden_fields_is_skipped() {
        with_clean_env(|| {
            std::env::set_var("SNOWSTOR_ORPHAN_GRACE_SECS", "-1");
            std::env::set_var("SNOWSTOR_STAGING_GRACE_SECS", "nope");
            std::env::set_var("SNOWSTOR_GC_ENABLED", "sometimes");

            // Without overrides the invalid env fails loading.
            assert_eq!(AppConfig::load(None), Err(CoreError::Config));

            let overrides = CliConfigOverrides {
                orphan_grace_secs: Some(2),
                staging_grace_secs: Some(3),
                gc_enabled: Some(false),
                ..CliConfigOverrides::default()
            };
            let config = AppConfig::load_with_overrides(None, &overrides).unwrap();
            assert_eq!(config.gc.orphan_grace_secs, 2);
            assert_eq!(config.gc.staging_grace_secs, 3);
            assert!(!config.gc.enabled);
        });
    }

    #[test]
    fn missing_or_malformed_toml_is_config_error() {
        with_clean_env(|| {
            assert_eq!(
                AppConfig::load(Some(Path::new("/nonexistent/snowstor.toml"))),
                Err(CoreError::Config)
            );

            let dir = tempfile::tempdir().unwrap();
            let bad = write_config(&dir, "not valid toml = [");
            assert_eq!(AppConfig::load(Some(&bad)), Err(CoreError::Config));

            let wrong_type = write_config(&dir, "[gc]\norphan_grace_secs = \"forever\"\n");
            assert_eq!(AppConfig::load(Some(&wrong_type)), Err(CoreError::Config));

            let bad_mode = write_config(
                &dir,
                "[[sources]]\nid = \"s1\"\nmode = \"push\"\ntree = \"main\"\npath = \"/tmp/x\"\n",
            );
            assert_eq!(AppConfig::load(Some(&bad_mode)), Err(CoreError::Config));
        });
    }

    #[test]
    fn validate_accepts_valid_source_ids_and_zero_cooldown() {
        for valid_id in [
            "a",
            "0",
            "Abc",
            "dropzone-1",
            "a.b_c-D9",
            &"a".repeat(MAX_SOURCE_ID_LEN),
        ] {
            let mut config = AppConfig::default();
            let mut source = sample_source(valid_id);
            source.cooldown_secs = 0;
            config.sources.push(source);
            assert_eq!(config.validate(), Ok(()), "expected valid id: {valid_id:?}");
        }
    }

    #[test]
    fn validate_rejects_invalid_source_id() {
        let too_long = "a".repeat(MAX_SOURCE_ID_LEN + 1);
        for invalid_id in [
            "",
            "-dash",
            ".dot",
            "_under",
            "has space",
            "has/slash",
            "has:colon",
            "é",
            too_long.as_str(),
        ] {
            let mut config = AppConfig::default();
            config.sources.push(sample_source(invalid_id));
            assert_eq!(
                config.validate(),
                Err(CoreError::Config),
                "expected invalid source id: {invalid_id:?}"
            );
        }
    }

    #[test]
    fn validate_rejects_duplicate_source_ids() {
        let mut config = AppConfig::default();
        config.sources.push(sample_source("dup"));
        config.sources.push(sample_source("dup"));
        assert_eq!(config.validate(), Err(CoreError::Config));
    }

    #[test]
    fn validate_rejects_bad_source_paths_trees_and_batches() {
        // Empty path.
        let mut config = AppConfig::default();
        let mut source = sample_source("s1");
        source.path = PathBuf::new();
        config.sources.push(source);
        assert_eq!(config.validate(), Err(CoreError::Config));

        // Invalid tree name surfaces the tree-name validation error.
        let mut config = AppConfig::default();
        let mut source = sample_source("s1");
        source.tree = "Bad/Tree".to_string();
        config.sources.push(source);
        assert_eq!(config.validate(), Err(CoreError::InvalidTreeName));

        // Batch limits must be at least one.
        let mut config = AppConfig::default();
        let mut source = sample_source("s1");
        source.batch_max_files = 0;
        config.sources.push(source);
        assert_eq!(config.validate(), Err(CoreError::Config));

        let mut config = AppConfig::default();
        let mut source = sample_source("s1");
        source.batch_max_bytes = 0;
        config.sources.push(source);
        assert_eq!(config.validate(), Err(CoreError::Config));
    }

    #[test]
    fn validate_rejects_zero_poll_interval_and_empty_paths() {
        let mut config = AppConfig::default();
        config.ingest.poll_interval_secs = 0;
        assert_eq!(config.validate(), Err(CoreError::Config));

        let mut config = AppConfig::default();
        config.server.http_bind = "   ".to_string();
        assert_eq!(config.validate(), Err(CoreError::Config));

        let mut config = AppConfig::default();
        config.paths.data_root = PathBuf::new();
        assert_eq!(config.validate(), Err(CoreError::Config));

        let mut config = AppConfig::default();
        config.paths.sqlite_path = PathBuf::new();
        assert_eq!(config.validate(), Err(CoreError::Config));

        // Zero poll interval from TOML/env fails through validate().
        with_clean_env(|| {
            std::env::set_var("SNOWSTOR_POLL_INTERVAL_SECS", "0");
            assert_eq!(AppConfig::load(None), Err(CoreError::Config));
        });
    }
}
