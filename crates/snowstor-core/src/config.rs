//! Runtime configuration loaded from defaults, TOML, and `SNOWSTOR_*` env vars.
//!
//! Precedence follows `docs/SPEC-v0.1.md` §8: environment variables override
//! the TOML config file, which overrides built-in defaults.

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::{CoreError, CoreResult};

/// Conditional-write behavior for S3 immutable and mutable objects.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConditionalWriteMode {
    /// Probe capability and fall back with warnings when unsupported.
    #[default]
    Auto,
    /// Fail closed when conditional writes are unsupported.
    Require,
    /// Do not use conditional write headers.
    Off,
}

impl fmt::Display for ConditionalWriteMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Auto => f.write_str("auto"),
            Self::Require => f.write_str("require"),
            Self::Off => f.write_str("off"),
        }
    }
}

impl FromStr for ConditionalWriteMode {
    type Err = CoreError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "require" => Ok(Self::Require),
            "off" => Ok(Self::Off),
            _ => Err(CoreError::Config),
        }
    }
}

/// S3 endpoint and credential configuration.
///
/// The [`fmt::Debug`] implementation redacts `secret_access_key` as
/// `"[REDACTED]"` whenever it is non-empty.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct S3Config {
    /// S3 endpoint URL.
    pub endpoint: String,
    /// Bucket name.
    pub bucket: String,
    /// S3 region.
    pub region: String,
    /// Access key ID (empty means unsigned dev mode).
    pub access_key_id: String,
    /// Secret access key (empty means unsigned dev mode).
    #[serde(skip_serializing)]
    pub secret_access_key: String,
    /// Conditional write mode.
    pub conditional_writes: ConditionalWriteMode,
}

impl S3Config {
    /// Validate S3 configuration invariants.
    pub fn validate(&self) -> CoreResult<()> {
        validate_endpoint(&self.endpoint)
    }
}

/// Validate an S3 endpoint URL, rejecting embedded credentials.
///
/// Endpoints of the form `https://user:password@host:8333` are rejected;
/// credentials must be supplied through the dedicated access key fields.
pub fn validate_endpoint(endpoint: &str) -> CoreResult<()> {
    let trimmed = endpoint.trim();
    if trimmed.is_empty() {
        return Err(CoreError::Config);
    }
    let authority = match trimmed.split_once("://") {
        Some((_, rest)) => rest,
        None => trimmed,
    };
    let authority = authority.split(['/', '?', '#']).next().unwrap_or("");
    if authority.contains('@') {
        return Err(CoreError::Config);
    }
    Ok(())
}

impl Default for S3Config {
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:8333".to_string(),
            bucket: "snowstor".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: String::new(),
            secret_access_key: String::new(),
            conditional_writes: ConditionalWriteMode::Auto,
        }
    }
}

impl fmt::Debug for S3Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let secret = if self.secret_access_key.is_empty() {
            ""
        } else {
            "[REDACTED]"
        };
        f.debug_struct("S3Config")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &secret)
            .field("conditional_writes", &self.conditional_writes)
            .finish()
    }
}

const DEFAULT_MAX_JSON_BODY_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_MAX_BLOB_BYTES: u64 = 64 * 1024 * 1024 * 1024;
const DEFAULT_REQUEST_TIMEOUT_SECS: u64 = 300;

fn default_max_json_body_bytes() -> usize {
    DEFAULT_MAX_JSON_BODY_BYTES
}

fn default_max_blob_bytes() -> u64 {
    DEFAULT_MAX_BLOB_BYTES
}

fn default_request_timeout_secs() -> u64 {
    DEFAULT_REQUEST_TIMEOUT_SECS
}

/// HTTP/HTTPS listener, TLS, and request safety-limit configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// Plaintext HTTP/1.1 + h2c bind address.
    pub http_bind: String,
    /// HTTPS (HTTP/1.1, HTTP/2 ALPN, HTTP/3 QUIC) bind address.
    pub tls_bind: String,
    /// Optional TLS certificate path; `None` uses an auto self-signed cert.
    pub tls_cert_path: Option<PathBuf>,
    /// Optional TLS private key path; `None` uses an auto self-signed cert.
    pub tls_key_path: Option<PathBuf>,
    /// Maximum accepted JSON request body size in bytes (default 32 MiB).
    #[serde(default = "default_max_json_body_bytes")]
    pub max_json_body_bytes: usize,
    /// Maximum accepted blob size in bytes (default 64 GiB).
    #[serde(default = "default_max_blob_bytes")]
    pub max_blob_bytes: u64,
    /// Maximum request handling time in seconds (default 300).
    #[serde(default = "default_request_timeout_secs")]
    pub request_timeout_secs: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            http_bind: "[::]:8080".to_string(),
            tls_bind: "[::]:8443".to_string(),
            tls_cert_path: None,
            tls_key_path: None,
            max_json_body_bytes: DEFAULT_MAX_JSON_BODY_BYTES,
            max_blob_bytes: DEFAULT_MAX_BLOB_BYTES,
            request_timeout_secs: DEFAULT_REQUEST_TIMEOUT_SECS,
        }
    }
}

/// Mark-and-sweep garbage collection configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct GcConfig {
    /// Grace period protecting recently uploaded unmarked objects (default 24h).
    pub grace_period_secs: u64,
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            grace_period_secs: 86_400,
        }
    }
}

/// `SnowFlake` versioned history retention configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FlakeConfig {
    /// Number of most recent flake history snapshots to retain (default 20).
    pub history_retention: usize,
}

impl Default for FlakeConfig {
    fn default() -> Self {
        Self {
            history_retention: 20,
        }
    }
}

/// Local SQLite sidecar configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SidecarConfig {
    /// Path to the local sidecar SQLite database.
    pub sqlite_path: PathBuf,
}

impl Default for SidecarConfig {
    fn default() -> Self {
        Self {
            sqlite_path: PathBuf::from("./snowstor-sidecar.sqlite"),
        }
    }
}

/// Phase 2+ SeaweedFS S3 Vector Buckets placeholder configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct VectorBucketConfig {
    /// Whether vector storage integration is enabled (reserved for Phase 2+).
    pub enabled: bool,
    /// Optional vector service endpoint.
    pub endpoint: Option<String>,
    /// Optional vector bucket/index name.
    pub bucket: Option<String>,
    /// Optional embedding dimension placeholder.
    pub dimension: Option<usize>,
}

/// Top-level SnowStor application configuration.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AppConfig {
    /// S3 storage configuration.
    pub s3: S3Config,
    /// Server listener and TLS configuration.
    pub server: ServerConfig,
    /// Garbage collection configuration.
    pub gc: GcConfig,
    /// Flake history configuration.
    pub flake: FlakeConfig,
    /// Local SQLite sidecar configuration.
    pub sidecar: SidecarConfig,
    /// Phase 2+ vector bucket placeholder configuration.
    pub vector: VectorBucketConfig,
}

/// CLI flag overrides applied after TOML and environment variables.
///
/// Fields left as `None` fall back to `SNOWSTOR_*` environment variables (if
/// present) and then the TOML/default value. Overridden fields ignore their
/// corresponding environment variable entirely so a valid CLI flag wins over
/// an invalid or stale env value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CliConfigOverrides {
    /// Override `s3.endpoint`.
    pub s3_endpoint: Option<String>,
    /// Override `s3.bucket`.
    pub s3_bucket: Option<String>,
    /// Override `s3.region`.
    pub s3_region: Option<String>,
    /// Override `s3.conditional_writes`.
    pub conditional_writes: Option<ConditionalWriteMode>,
    /// Override `server.http_bind`.
    pub http_bind: Option<String>,
    /// Override `server.tls_bind`.
    pub tls_bind: Option<String>,
    /// Override `server.tls_cert_path`.
    pub tls_cert_path: Option<PathBuf>,
    /// Override `server.tls_key_path`.
    pub tls_key_path: Option<PathBuf>,
    /// Override `gc.grace_period_secs`.
    pub gc_grace_period_secs: Option<u64>,
    /// Override `flake.history_retention`.
    pub flake_history_retention: Option<usize>,
    /// Override `sidecar.sqlite_path`.
    pub sqlite_path: Option<PathBuf>,
}

impl AppConfig {
    /// Load configuration applying defaults -> TOML file -> `SNOWSTOR_*` env vars.
    pub fn load(config_path: Option<&Path>) -> CoreResult<Self> {
        Self::load_with_overrides(config_path, &CliConfigOverrides::default())
    }

    /// Load configuration applying defaults -> TOML file -> `SNOWSTOR_*` env
    /// vars -> CLI overrides, validating only the final merged configuration.
    ///
    /// Environment variables for fields explicitly overridden by `overrides`
    /// are skipped entirely, so an invalid env value for a field supplied on
    /// the command line cannot fail loading. After overrides are applied the
    /// final configuration is validated with [`AppConfig::validate`].
    pub fn load_with_overrides(
        config_path: Option<&Path>,
        overrides: &CliConfigOverrides,
    ) -> CoreResult<Self> {
        let mut config = match config_path {
            Some(path) => {
                let contents = std::fs::read_to_string(path).map_err(|_| CoreError::Config)?;
                toml::from_str::<AppConfig>(&contents).map_err(|_| CoreError::Config)?
            }
            None => AppConfig::default(),
        };
        config.apply_env_with_overrides(overrides)?;
        config.apply_overrides(overrides);
        config.validate()?;
        Ok(config)
    }

    /// Validate the merged configuration.
    pub fn validate(&self) -> CoreResult<()> {
        self.s3.validate()
    }

    /// Apply CLI overrides to this config.
    pub fn apply_overrides(&mut self, overrides: &CliConfigOverrides) {
        if let Some(value) = &overrides.s3_endpoint {
            self.s3.endpoint = value.clone();
        }
        if let Some(value) = &overrides.s3_bucket {
            self.s3.bucket = value.clone();
        }
        if let Some(value) = &overrides.s3_region {
            self.s3.region = value.clone();
        }
        if let Some(value) = overrides.conditional_writes {
            self.s3.conditional_writes = value;
        }
        if let Some(value) = &overrides.http_bind {
            self.server.http_bind = value.clone();
        }
        if let Some(value) = &overrides.tls_bind {
            self.server.tls_bind = value.clone();
        }
        if let Some(value) = &overrides.tls_cert_path {
            self.server.tls_cert_path = Some(value.clone());
        }
        if let Some(value) = &overrides.tls_key_path {
            self.server.tls_key_path = Some(value.clone());
        }
        if let Some(value) = overrides.gc_grace_period_secs {
            self.gc.grace_period_secs = value;
        }
        if let Some(value) = overrides.flake_history_retention {
            self.flake.history_retention = value;
        }
        if let Some(value) = &overrides.sqlite_path {
            self.sidecar.sqlite_path = value.clone();
        }
    }

    /// Apply `SNOWSTOR_*` environment variable overrides to this config.
    pub fn apply_env(&mut self) -> CoreResult<()> {
        self.apply_env_with_overrides(&CliConfigOverrides::default())?;
        self.validate()
    }

    /// Apply `SNOWSTOR_*` environment variables except for fields overridden by
    /// `overrides`.
    fn apply_env_with_overrides(&mut self, overrides: &CliConfigOverrides) -> CoreResult<()> {
        if overrides.s3_endpoint.is_none() {
            if let Some(value) = env_var("SNOWSTOR_S3_ENDPOINT")? {
                self.s3.endpoint = value;
            }
        }
        if overrides.s3_bucket.is_none() {
            if let Some(value) = env_var("SNOWSTOR_S3_BUCKET")? {
                self.s3.bucket = value;
            }
        }
        if overrides.s3_region.is_none() {
            if let Some(value) = env_var("SNOWSTOR_S3_REGION")? {
                self.s3.region = value;
            }
        }
        if let Some(value) = env_var("SNOWSTOR_S3_ACCESS_KEY")? {
            self.s3.access_key_id = value;
        }
        if let Some(value) = env_var("SNOWSTOR_S3_SECRET_KEY")? {
            self.s3.secret_access_key = value;
        }
        if overrides.conditional_writes.is_none() {
            if let Some(value) = env_var("SNOWSTOR_S3_CONDITIONAL_WRITES")? {
                self.s3.conditional_writes = value.parse::<ConditionalWriteMode>()?;
            }
        }
        if overrides.http_bind.is_none() {
            if let Some(value) = env_var("SNOWSTOR_HTTP_BIND")? {
                self.server.http_bind = value;
            }
        }
        if overrides.tls_bind.is_none() {
            if let Some(value) = env_var("SNOWSTOR_TLS_BIND")? {
                self.server.tls_bind = value;
            }
        }
        if overrides.tls_cert_path.is_none() {
            if let Some(value) = env_var("SNOWSTOR_TLS_CERT_PATH")? {
                self.server.tls_cert_path = if value.is_empty() {
                    None
                } else {
                    Some(PathBuf::from(value))
                };
            }
        }
        if overrides.tls_key_path.is_none() {
            if let Some(value) = env_var("SNOWSTOR_TLS_KEY_PATH")? {
                self.server.tls_key_path = if value.is_empty() {
                    None
                } else {
                    Some(PathBuf::from(value))
                };
            }
        }
        if overrides.gc_grace_period_secs.is_none() {
            if let Some(value) = env_var("SNOWSTOR_GC_GRACE_PERIOD_SECS")? {
                self.gc.grace_period_secs = value.parse::<u64>().map_err(|_| CoreError::Config)?;
            }
        }
        if overrides.flake_history_retention.is_none() {
            if let Some(value) = env_var("SNOWSTOR_FLAKE_HISTORY_RETENTION")? {
                self.flake.history_retention =
                    value.parse::<usize>().map_err(|_| CoreError::Config)?;
            }
        }
        if overrides.sqlite_path.is_none() {
            if let Some(value) = env_var("SNOWSTOR_SQLITE_PATH")? {
                self.sidecar.sqlite_path = PathBuf::from(value);
            }
        }
        if let Some(value) = env_var("SNOWSTOR_MAX_JSON_BODY_BYTES")? {
            self.server.max_json_body_bytes =
                value.parse::<usize>().map_err(|_| CoreError::Config)?;
        }
        if let Some(value) = env_var("SNOWSTOR_MAX_BLOB_BYTES")? {
            self.server.max_blob_bytes = value.parse::<u64>().map_err(|_| CoreError::Config)?;
        }
        if let Some(value) = env_var("SNOWSTOR_REQUEST_TIMEOUT_SECS")? {
            self.server.request_timeout_secs =
                value.parse::<u64>().map_err(|_| CoreError::Config)?;
        }
        Ok(())
    }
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

    const ENV_NAMES: [&str; 16] = [
        "SNOWSTOR_S3_ENDPOINT",
        "SNOWSTOR_S3_BUCKET",
        "SNOWSTOR_S3_REGION",
        "SNOWSTOR_S3_ACCESS_KEY",
        "SNOWSTOR_S3_SECRET_KEY",
        "SNOWSTOR_S3_CONDITIONAL_WRITES",
        "SNOWSTOR_HTTP_BIND",
        "SNOWSTOR_TLS_BIND",
        "SNOWSTOR_TLS_CERT_PATH",
        "SNOWSTOR_TLS_KEY_PATH",
        "SNOWSTOR_GC_GRACE_PERIOD_SECS",
        "SNOWSTOR_FLAKE_HISTORY_RETENTION",
        "SNOWSTOR_SQLITE_PATH",
        "SNOWSTOR_MAX_JSON_BODY_BYTES",
        "SNOWSTOR_MAX_BLOB_BYTES",
        "SNOWSTOR_REQUEST_TIMEOUT_SECS",
    ];

    fn clear_env() {
        for name in ENV_NAMES {
            std::env::remove_var(name);
        }
    }

    #[test]
    fn defaults_match_specification() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_env();

        let config = AppConfig::load(None).unwrap();
        assert_eq!(config.s3.endpoint, "http://127.0.0.1:8333");
        assert_eq!(config.s3.bucket, "snowstor");
        assert_eq!(config.s3.region, "us-east-1");
        assert_eq!(config.s3.access_key_id, "");
        assert_eq!(config.s3.secret_access_key, "");
        assert_eq!(config.s3.conditional_writes, ConditionalWriteMode::Auto);
        assert_eq!(config.server.http_bind, "[::]:8080");
        assert_eq!(config.server.tls_bind, "[::]:8443");
        assert_eq!(config.server.tls_cert_path, None);
        assert_eq!(config.server.tls_key_path, None);
        assert_eq!(config.server.max_json_body_bytes, 32 * 1024 * 1024);
        assert_eq!(config.server.max_blob_bytes, 64 * 1024 * 1024 * 1024);
        assert_eq!(config.server.request_timeout_secs, 300);
        assert_eq!(config.gc.grace_period_secs, 86_400);
        assert_eq!(config.flake.history_retention, 20);
        assert_eq!(
            config.sidecar.sqlite_path,
            PathBuf::from("./snowstor-sidecar.sqlite")
        );
        assert!(!config.vector.enabled);
        clear_env();
    }

    #[test]
    fn loads_toml_and_env_overrides_toml() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_env();

        let path =
            std::env::temp_dir().join(format!("snowstor-core-config-{}.toml", std::process::id()));
        let toml = r#"
[s3]
endpoint = "http://example.test:8333"
bucket = "toml-bucket"
region = "eu-west-1"
access_key_id = "toml-access"
secret_access_key = "toml-secret"
conditional_writes = "require"

[server]
http_bind = "127.0.0.1:9000"
tls_bind = "127.0.0.1:9443"
tls_cert_path = "/tmp/cert.pem"
tls_key_path = "/tmp/key.pem"
max_json_body_bytes = 1048576
max_blob_bytes = 2147483648
request_timeout_secs = 60

[gc]
grace_period_secs = 3600

[flake]
history_retention = 5

[sidecar]
sqlite_path = "/tmp/sidecar.sqlite"

[vector]
enabled = true
endpoint = "http://127.0.0.1:9001"
bucket = "vectors"
dimension = 768
"#;
        std::fs::write(&path, toml).unwrap();

        let config = AppConfig::load(Some(&path)).unwrap();
        assert_eq!(config.s3.endpoint, "http://example.test:8333");
        assert_eq!(config.s3.bucket, "toml-bucket");
        assert_eq!(config.s3.region, "eu-west-1");
        assert_eq!(config.s3.access_key_id, "toml-access");
        assert_eq!(config.s3.secret_access_key, "toml-secret");
        let loaded_debug = format!("{config:?}");
        assert!(loaded_debug.contains("[REDACTED]"));
        assert!(!loaded_debug.contains("toml-secret"));
        assert_eq!(config.s3.conditional_writes, ConditionalWriteMode::Require);
        assert_eq!(config.server.http_bind, "127.0.0.1:9000");
        assert_eq!(config.server.tls_bind, "127.0.0.1:9443");
        assert_eq!(
            config.server.tls_cert_path,
            Some(PathBuf::from("/tmp/cert.pem"))
        );
        assert_eq!(
            config.server.tls_key_path,
            Some(PathBuf::from("/tmp/key.pem"))
        );
        assert_eq!(config.server.max_json_body_bytes, 1_048_576);
        assert_eq!(config.server.max_blob_bytes, 2_147_483_648);
        assert_eq!(config.server.request_timeout_secs, 60);
        assert_eq!(config.gc.grace_period_secs, 3600);
        assert_eq!(config.flake.history_retention, 5);
        assert_eq!(
            config.sidecar.sqlite_path,
            PathBuf::from("/tmp/sidecar.sqlite")
        );
        assert!(config.vector.enabled);
        assert_eq!(config.vector.dimension, Some(768));

        // Env overrides TOML.
        std::env::set_var("SNOWSTOR_S3_ENDPOINT", "http://env.test:8333");
        std::env::set_var("SNOWSTOR_S3_BUCKET", "env-bucket");
        std::env::set_var("SNOWSTOR_S3_REGION", "ap-south-1");
        std::env::set_var("SNOWSTOR_S3_ACCESS_KEY", "env-access");
        std::env::set_var("SNOWSTOR_S3_SECRET_KEY", "env-secret");
        std::env::set_var("SNOWSTOR_S3_CONDITIONAL_WRITES", "off");
        std::env::set_var("SNOWSTOR_HTTP_BIND", "0.0.0.0:18080");
        std::env::set_var("SNOWSTOR_TLS_BIND", "0.0.0.0:18443");
        std::env::set_var("SNOWSTOR_TLS_CERT_PATH", "/env/cert.pem");
        std::env::set_var("SNOWSTOR_TLS_KEY_PATH", "/env/key.pem");
        std::env::set_var("SNOWSTOR_GC_GRACE_PERIOD_SECS", "120");
        std::env::set_var("SNOWSTOR_FLAKE_HISTORY_RETENTION", "7");
        std::env::set_var("SNOWSTOR_SQLITE_PATH", "/env/sidecar.sqlite");
        std::env::set_var("SNOWSTOR_MAX_JSON_BODY_BYTES", "4194304");
        std::env::set_var("SNOWSTOR_MAX_BLOB_BYTES", "8589934592");
        std::env::set_var("SNOWSTOR_REQUEST_TIMEOUT_SECS", "45");

        let overridden = AppConfig::load(Some(&path)).unwrap();
        assert_eq!(overridden.s3.endpoint, "http://env.test:8333");
        assert_eq!(overridden.s3.bucket, "env-bucket");
        assert_eq!(overridden.s3.region, "ap-south-1");
        assert_eq!(overridden.s3.access_key_id, "env-access");
        assert_eq!(overridden.s3.secret_access_key, "env-secret");
        assert_eq!(overridden.s3.conditional_writes, ConditionalWriteMode::Off);
        assert_eq!(overridden.server.http_bind, "0.0.0.0:18080");
        assert_eq!(overridden.server.tls_bind, "0.0.0.0:18443");
        assert_eq!(
            overridden.server.tls_cert_path,
            Some(PathBuf::from("/env/cert.pem"))
        );
        assert_eq!(
            overridden.server.tls_key_path,
            Some(PathBuf::from("/env/key.pem"))
        );
        assert_eq!(overridden.gc.grace_period_secs, 120);
        assert_eq!(overridden.flake.history_retention, 7);
        assert_eq!(
            overridden.sidecar.sqlite_path,
            PathBuf::from("/env/sidecar.sqlite")
        );
        assert_eq!(overridden.server.max_json_body_bytes, 4_194_304);
        assert_eq!(overridden.server.max_blob_bytes, 8_589_934_592);
        assert_eq!(overridden.server.request_timeout_secs, 45);

        // Partial TOML keeps defaults for omitted fields.
        let partial_path = std::env::temp_dir().join(format!(
            "snowstor-core-config-partial-{}.toml",
            std::process::id()
        ));
        std::fs::write(&partial_path, "[gc]\ngrace_period_secs = 42\n").unwrap();
        clear_env();
        let partial = AppConfig::load(Some(&partial_path)).unwrap();
        assert_eq!(partial.gc.grace_period_secs, 42);
        assert_eq!(partial.s3.bucket, "snowstor");
        assert_eq!(partial.flake.history_retention, 20);
        assert_eq!(partial.server.http_bind, "[::]:8080");
        assert_eq!(partial.server.max_json_body_bytes, 32 * 1024 * 1024);
        assert_eq!(partial.server.max_blob_bytes, 64 * 1024 * 1024 * 1024);
        assert_eq!(partial.server.request_timeout_secs, 300);

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&partial_path);
        clear_env();
    }

    #[test]
    fn invalid_env_values_and_missing_file_are_config_errors() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_env();

        assert_eq!(
            AppConfig::load(Some(Path::new("/nonexistent/snowstor-config.toml"))),
            Err(CoreError::Config)
        );

        std::env::set_var("SNOWSTOR_GC_GRACE_PERIOD_SECS", "not-a-number");
        assert_eq!(AppConfig::load(None), Err(CoreError::Config));
        clear_env();

        std::env::set_var("SNOWSTOR_FLAKE_HISTORY_RETENTION", "-1");
        assert_eq!(AppConfig::load(None), Err(CoreError::Config));
        clear_env();

        std::env::set_var("SNOWSTOR_S3_CONDITIONAL_WRITES", "sometimes");
        assert_eq!(AppConfig::load(None), Err(CoreError::Config));
        clear_env();

        std::env::set_var("SNOWSTOR_MAX_JSON_BODY_BYTES", "not-a-number");
        assert_eq!(AppConfig::load(None), Err(CoreError::Config));
        clear_env();

        std::env::set_var("SNOWSTOR_MAX_BLOB_BYTES", "-1");
        assert_eq!(AppConfig::load(None), Err(CoreError::Config));
        clear_env();

        std::env::set_var("SNOWSTOR_REQUEST_TIMEOUT_SECS", "forever");
        assert_eq!(AppConfig::load(None), Err(CoreError::Config));
        clear_env();

        let bad_path = std::env::temp_dir().join(format!(
            "snowstor-core-config-bad-{}.toml",
            std::process::id()
        ));
        std::fs::write(&bad_path, "not valid toml = [").unwrap();
        assert_eq!(AppConfig::load(Some(&bad_path)), Err(CoreError::Config));
        let _ = std::fs::remove_file(&bad_path);
    }

    #[test]
    fn debug_redacts_non_empty_secret_access_key() {
        let config = S3Config {
            secret_access_key: "super-secret-value".to_string(),
            ..S3Config::default()
        };
        let debug = format!("{config:?}");
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains("super-secret-value"));

        let app = AppConfig {
            s3: config,
            ..AppConfig::default()
        };
        let app_debug = format!("{app:?}");
        assert!(app_debug.contains("[REDACTED]"));
        assert!(!app_debug.contains("super-secret-value"));

        // Empty secret is not displayed as redacted.
        let empty = S3Config::default();
        let empty_debug = format!("{empty:?}");
        assert!(!empty_debug.contains("[REDACTED]"));
    }

    #[test]
    fn secret_access_key_is_never_serialized() {
        let config = S3Config {
            secret_access_key: "super-secret-value".to_string(),
            ..S3Config::default()
        };
        let json = serde_json::to_string(&config).unwrap();
        assert!(!json.contains("secret_access_key"));
        assert!(!json.contains("super-secret-value"));

        let toml = toml::to_string(&config).unwrap();
        assert!(!toml.contains("secret_access_key"));
        assert!(!toml.contains("super-secret-value"));
    }

    #[test]
    fn endpoint_with_embedded_credentials_is_rejected() {
        assert_eq!(
            validate_endpoint("http://user:pass@host:8333"),
            Err(CoreError::Config)
        );
        assert_eq!(
            validate_endpoint("https://user@host:8333/path"),
            Err(CoreError::Config)
        );
        assert_eq!(validate_endpoint("http://127.0.0.1:8333"), Ok(()));
        assert_eq!(validate_endpoint("https://s3.example.test/prefix"), Ok(()));
        assert_eq!(validate_endpoint(""), Err(CoreError::Config));

        let _guard = ENV_LOCK.lock().unwrap();
        clear_env();
        std::env::set_var("SNOWSTOR_S3_ENDPOINT", "http://user:pass@host:8333");
        assert_eq!(AppConfig::load(None), Err(CoreError::Config));
        clear_env();
    }

    #[test]
    fn load_with_overrides_applies_cli_before_validation() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_env();

        // Invalid env values for overridden fields are skipped entirely.
        std::env::set_var("SNOWSTOR_GC_GRACE_PERIOD_SECS", "not-a-number");
        std::env::set_var("SNOWSTOR_FLAKE_HISTORY_RETENTION", "-1");
        std::env::set_var("SNOWSTOR_S3_CONDITIONAL_WRITES", "sometimes");
        std::env::set_var("SNOWSTOR_S3_ENDPOINT", "http://user:secret@host:8333");
        std::env::set_var("SNOWSTOR_S3_BUCKET", "env-bucket");

        let overrides = CliConfigOverrides {
            s3_endpoint: Some("http://127.0.0.1:9333".to_string()),
            s3_bucket: Some("cli-bucket".to_string()),
            s3_region: Some("cli-region".to_string()),
            conditional_writes: Some(ConditionalWriteMode::Require),
            http_bind: Some("127.0.0.1:18080".to_string()),
            tls_bind: Some("127.0.0.1:18443".to_string()),
            tls_cert_path: Some(PathBuf::from("/cli/cert.pem")),
            tls_key_path: Some(PathBuf::from("/cli/key.pem")),
            gc_grace_period_secs: Some(42),
            flake_history_retention: Some(7),
            sqlite_path: Some(PathBuf::from("/cli/sidecar.sqlite")),
        };
        let config = AppConfig::load_with_overrides(None, &overrides).unwrap();
        assert_eq!(config.s3.endpoint, "http://127.0.0.1:9333");
        assert_eq!(config.s3.bucket, "cli-bucket");
        assert_eq!(config.s3.region, "cli-region");
        assert_eq!(config.s3.conditional_writes, ConditionalWriteMode::Require);
        assert_eq!(config.server.http_bind, "127.0.0.1:18080");
        assert_eq!(config.server.tls_bind, "127.0.0.1:18443");
        assert_eq!(
            config.server.tls_cert_path,
            Some(PathBuf::from("/cli/cert.pem"))
        );
        assert_eq!(
            config.server.tls_key_path,
            Some(PathBuf::from("/cli/key.pem"))
        );
        assert_eq!(config.gc.grace_period_secs, 42);
        assert_eq!(config.flake.history_retention, 7);
        assert_eq!(
            config.sidecar.sqlite_path,
            PathBuf::from("/cli/sidecar.sqlite")
        );

        // Non-overridden env fields still apply.
        clear_env();
        std::env::set_var("SNOWSTOR_S3_BUCKET", "env-bucket");
        std::env::set_var("SNOWSTOR_GC_GRACE_PERIOD_SECS", "99");
        let partial = AppConfig::load_with_overrides(
            None,
            &CliConfigOverrides {
                gc_grace_period_secs: Some(11),
                ..CliConfigOverrides::default()
            },
        )
        .unwrap();
        assert_eq!(partial.gc.grace_period_secs, 11);
        assert_eq!(partial.s3.bucket, "env-bucket");
        clear_env();

        // Invalid TOML values for overridden fields are replaced before validation.
        let path = std::env::temp_dir().join(format!(
            "snowstor-core-config-overrides-{}.toml",
            std::process::id()
        ));
        std::fs::write(&path, "[s3]\nendpoint = \"http://user:secret@host:8333\"\n").unwrap();
        assert_eq!(AppConfig::load(Some(&path)), Err(CoreError::Config));
        let overridden = AppConfig::load_with_overrides(
            Some(&path),
            &CliConfigOverrides {
                s3_endpoint: Some("http://127.0.0.1:8333".to_string()),
                ..CliConfigOverrides::default()
            },
        )
        .unwrap();
        assert_eq!(overridden.s3.endpoint, "http://127.0.0.1:8333");
        let _ = std::fs::remove_file(&path);

        // The final merged configuration is still validated.
        let invalid = AppConfig::load_with_overrides(
            None,
            &CliConfigOverrides {
                s3_endpoint: Some("http://user:secret@host:8333".to_string()),
                ..CliConfigOverrides::default()
            },
        );
        assert_eq!(invalid, Err(CoreError::Config));
        clear_env();
    }

    #[test]
    fn conditional_write_mode_parsing_and_display() {
        assert_eq!(
            "auto".parse::<ConditionalWriteMode>().unwrap(),
            ConditionalWriteMode::Auto
        );
        assert_eq!(
            "require".parse::<ConditionalWriteMode>().unwrap(),
            ConditionalWriteMode::Require
        );
        assert_eq!(
            "off".parse::<ConditionalWriteMode>().unwrap(),
            ConditionalWriteMode::Off
        );
        assert_eq!(ConditionalWriteMode::default(), ConditionalWriteMode::Auto);
        assert_eq!(ConditionalWriteMode::Auto.to_string(), "auto");
        assert_eq!(ConditionalWriteMode::Require.to_string(), "require");
        assert_eq!(ConditionalWriteMode::Off.to_string(), "off");
        assert!("bogus".parse::<ConditionalWriteMode>().is_err());
    }
}
