//! Clap CLI definitions and command execution for the `snow` binary.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{anyhow, Context, Result};
use clap::{Args, Parser, Subcommand, ValueEnum};
use serde::Serialize;
use snowstor_api::{AppState, RunningServer, ServerBindConfig};
use snowstor_core::{
    validate_relative_path, AppConfig, CliConfigOverrides, ConditionalWriteMode, SnowPath,
    TreeCompression, TreeKey,
};
use snowstor_sidecar::SidecarDb;
use snowstor_storage::{ObjectStore, S3ObjectStore, SnowStore, StorageError};

use crate::client::{ClientConfig, ProtocolMode, SnowClient};
use crate::fs_ops::{
    derive_path, export_object, export_tree, import_path, DeriveOptions, ImportOptions,
};

/// SnowStor v0.1 command-line interface.
#[derive(Debug, Parser)]
#[command(name = "snow", version, about = "SnowStor v0.1 command-line client")]
pub struct Cli {
    /// Global connection/output flags.
    #[command(flatten)]
    pub global: GlobalArgs,
    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: Command,
}

/// Global flags accepted by every subcommand.
#[derive(Debug, Clone, Args)]
pub struct GlobalArgs {
    /// Path to a TOML configuration file (used by `serve`).
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,
    /// SnowStor API endpoint base URL.
    #[arg(
        long,
        global = true,
        value_name = "URL",
        env = "SNOWSTOR_API_ENDPOINT",
        default_value = "http://127.0.0.1:8080"
    )]
    pub endpoint: String,
    /// Transport protocol mode.
    #[arg(long, global = true, value_enum, default_value_t = ProtocolMode::Auto)]
    pub protocol: ProtocolMode,
    /// Path to a PEM CA certificate for TLS/QUIC verification.
    #[arg(long, global = true, value_name = "PATH")]
    pub ca_cert: Option<PathBuf>,
    /// Explicitly skip TLS certificate verification.
    #[arg(long, global = true)]
    pub insecure: bool,
    /// Emit machine-readable JSON output.
    #[arg(long, global = true)]
    pub json: bool,
}

/// Compression mode accepted by `snow import`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum CompressionArg {
    /// Uncompressed JSONL tree.
    #[value(name = "none")]
    None,
    /// Zstandard-compressed tree.
    #[value(name = "zstd")]
    Zstd,
}

impl From<CompressionArg> for TreeCompression {
    fn from(value: CompressionArg) -> Self {
        match value {
            CompressionArg::None => TreeCompression::None,
            CompressionArg::Zstd => TreeCompression::Zstd,
        }
    }
}

/// Conditional-write mode accepted by `snow serve`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ConditionalWritesArg {
    /// Probe capability and fall back with warnings when unsupported.
    #[value(name = "auto")]
    Auto,
    /// Fail closed when conditional writes are unsupported.
    #[value(name = "require")]
    Require,
    /// Do not use conditional write headers.
    #[value(name = "off")]
    Off,
}

impl From<ConditionalWritesArg> for ConditionalWriteMode {
    fn from(value: ConditionalWritesArg) -> Self {
        match value {
            ConditionalWritesArg::Auto => ConditionalWriteMode::Auto,
            ConditionalWritesArg::Require => ConditionalWriteMode::Require,
            ConditionalWritesArg::Off => ConditionalWriteMode::Off,
        }
    }
}

/// Optional command-line overrides for `snow serve`.
///
/// Precedence is CLI flags > environment variables > TOML config file >
/// built-in defaults. Credentials are intentionally not accepted as CLI flags
/// so they never appear in process arguments.
#[derive(Debug, Clone, Default, Args)]
pub struct ServeArgs {
    /// S3 endpoint URL override.
    #[arg(long = "s3-endpoint", value_name = "URL")]
    pub s3_endpoint: Option<String>,
    /// S3 bucket override.
    #[arg(long = "s3-bucket", value_name = "BUCKET")]
    pub s3_bucket: Option<String>,
    /// S3 region override.
    #[arg(long = "s3-region", value_name = "REGION")]
    pub s3_region: Option<String>,
    /// Conditional-write mode override.
    #[arg(long = "conditional-writes", value_enum, value_name = "MODE")]
    pub conditional_writes: Option<ConditionalWritesArg>,
    /// Plaintext HTTP/1.1 + h2c bind address override.
    #[arg(long = "http-bind", value_name = "ADDR")]
    pub http_bind: Option<String>,
    /// HTTPS/HTTP/2/HTTP/3 bind address override.
    #[arg(long = "tls-bind", value_name = "ADDR")]
    pub tls_bind: Option<String>,
    /// TLS certificate PEM path override.
    #[arg(long = "tls-cert-path", value_name = "PATH")]
    pub tls_cert_path: Option<PathBuf>,
    /// TLS private key PEM path override.
    #[arg(long = "tls-key-path", value_name = "PATH")]
    pub tls_key_path: Option<PathBuf>,
    /// GC grace-period override in seconds.
    #[arg(long = "gc-grace-period-secs", value_name = "SECS")]
    pub gc_grace_period_secs: Option<u64>,
    /// Flake history retention override.
    #[arg(long = "flake-history-retention", value_name = "N")]
    pub flake_history_retention: Option<usize>,
    /// Sidecar SQLite database path override.
    #[arg(long = "sqlite-path", value_name = "PATH")]
    pub sqlite_path: Option<PathBuf>,
}

impl ServeArgs {
    /// Convert parsed CLI flags into configuration overrides applied before
    /// environment variables and validation.
    pub fn to_overrides(&self) -> CliConfigOverrides {
        CliConfigOverrides {
            s3_endpoint: self.s3_endpoint.clone(),
            s3_bucket: self.s3_bucket.clone(),
            s3_region: self.s3_region.clone(),
            conditional_writes: self.conditional_writes.map(Into::into),
            http_bind: self.http_bind.clone(),
            tls_bind: self.tls_bind.clone(),
            tls_cert_path: self.tls_cert_path.clone(),
            tls_key_path: self.tls_key_path.clone(),
            gc_grace_period_secs: self.gc_grace_period_secs,
            flake_history_retention: self.flake_history_retention,
            sqlite_path: self.sqlite_path.clone(),
        }
    }
}

/// Load the effective `serve` configuration with CLI flags taking precedence
/// over environment variables and the TOML config file, validating only after
/// all overrides have been applied.
pub fn load_serve_config(global: &GlobalArgs, serve: &ServeArgs) -> Result<AppConfig> {
    AppConfig::load_with_overrides(global.config.as_deref(), &serve.to_overrides())
        .context("failed to load SnowStor configuration")
}

/// Top-level subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Start the multi-protocol SnowStor API server.
    Serve(ServeArgs),
    /// Query server health and capabilities.
    Health,
    /// Import a local file or directory.
    Import(ImportArgs),
    /// Derive an updated object and cascade through referencing ancestors.
    Derive(DeriveArgs),
    /// Export a snow object or FS tree to a local directory.
    Export(ExportArgs),
    /// Inspect and mutate the active SnowFlake.
    Flake {
        /// Flake subcommand.
        #[command(subcommand)]
        command: FlakeCommand,
    },
    /// Inspect and diff immutable FsTree snapshots.
    Tree {
        /// Tree subcommand.
        #[command(subcommand)]
        command: TreeCommand,
    },
    /// Compute the transitive closure of a snow object.
    Closure {
        /// Snow path to inspect.
        snow_path: String,
    },
    /// Compute direct referrers of a snow object.
    Referrers {
        /// Snow path to inspect.
        snow_path: String,
    },
    /// Run Mark-and-Sweep garbage collection.
    Gc(GcArgs),
    /// Run an integrity scrub over all live objects.
    Verify,
    /// Query the SQLite sidecar.
    Sidecar {
        /// Sidecar subcommand.
        #[command(subcommand)]
        command: SidecarCommand,
    },
}

/// Arguments for `snow import`.
#[derive(Debug, Args)]
pub struct ImportArgs {
    /// Local file or directory to import.
    pub path: PathBuf,
    /// Optional manifest display name.
    #[arg(long)]
    pub name: Option<String>,
    /// Directly pin the imported object in the active flake.
    #[arg(long)]
    pub pin: bool,
    /// Attach the imported object to this tree identifier.
    #[arg(long)]
    pub tree: Option<String>,
    /// Virtual path inside the tree.
    #[arg(long = "virtual-path")]
    pub virtual_path: Option<String>,
    /// Compression mode for the created tree snapshot.
    #[arg(long, value_enum, default_value_t = CompressionArg::None)]
    pub compression: CompressionArg,
    /// Local SQLite sidecar path for passive cues/committed records.
    #[arg(long = "sqlite-path")]
    pub sqlite_path: Option<PathBuf>,
    /// Attach a child snow object reference (`<rel_path>=<snow_path>`); repeatable.
    #[arg(long = "reference", value_name = "REL_PATH=SNOW_PATH")]
    pub references: Vec<String>,
}

/// Arguments for `snow derive`.
#[derive(Debug, Args)]
pub struct DeriveArgs {
    /// Existing snow path to replace.
    pub old_snow_path: String,
    /// Local file or directory with the replacement contents.
    pub path: PathBuf,
    /// Optional manifest display name.
    #[arg(long)]
    pub name: Option<String>,
    /// Restrict cascade updates to this tree identifier; repeatable.
    #[arg(long = "tree")]
    pub tree: Vec<String>,
    /// Attach a child snow object reference (`<rel_path>=<snow_path>`); repeatable.
    #[arg(long = "reference", value_name = "REL_PATH=SNOW_PATH")]
    pub references: Vec<String>,
    /// Local SQLite sidecar path for passive cues/committed records.
    #[arg(long = "sqlite-path")]
    pub sqlite_path: Option<PathBuf>,
}

/// Arguments for `snow export`.
#[derive(Debug, Args)]
pub struct ExportArgs {
    /// Snow path to export (mutually exclusive with `--tree`).
    pub snow_path: Option<String>,
    /// Active tree id or persisted tree key to export (mutually exclusive with `<snow_path>`).
    #[arg(long)]
    pub tree: Option<String>,
    /// Optional virtual path prefix filter (requires `--tree`).
    #[arg(long = "virtual-path")]
    pub virtual_path: Option<String>,
    /// Output directory root.
    #[arg(long)]
    pub output: PathBuf,
}

/// `snow flake` subcommands.
#[derive(Debug, Subcommand)]
pub enum FlakeCommand {
    /// Show the active SnowFlake.
    Show,
    /// List retained SnowFlake history entries.
    History,
    /// Directly pin a snow object.
    Pin {
        /// Snow path to pin.
        snow_path: String,
    },
    /// Unpin a directly pinned snow object.
    Unpin {
        /// Snow path to unpin.
        snow_path: String,
    },
    /// Pin or advance a tree snapshot.
    PinTree {
        /// Tree identifier.
        tree_id: String,
        /// Persisted tree key.
        tree_key: String,
    },
    /// Unpin a tree from the active flake.
    UnpinTree {
        /// Tree identifier.
        tree_id: String,
    },
    /// Roll back to a retained historical generation.
    Rollback {
        /// Retained historical generation to restore.
        target_generation: u64,
    },
}

/// `snow tree` subcommands.
#[derive(Debug, Subcommand)]
pub enum TreeCommand {
    /// Show an immutable FsTree snapshot.
    Show {
        /// Persisted tree key.
        tree_key: String,
    },
    /// Diff two FsTree snapshots.
    Diff {
        /// Source tree key.
        from_tree_key: String,
        /// Target tree key.
        to_tree_key: String,
    },
    /// List active pinned trees from the SnowFlake.
    List,
    /// Cache an explicit tree key or all active pinned trees in the sidecar.
    Cache {
        /// Optional persisted tree key to cache.
        tree_key: Option<String>,
    },
}

/// Arguments for `snow gc`.
#[derive(Debug, Args)]
pub struct GcArgs {
    /// Report keys that would be deleted without deleting anything.
    #[arg(long)]
    pub dry_run: bool,
    /// Grace-period override in seconds.
    #[arg(long)]
    pub grace_period_secs: Option<u64>,
    /// Allow destructive GC when `meta/snow.flake` is missing.
    #[arg(long)]
    pub allow_empty_root: bool,
}

/// `snow sidecar` subcommands.
#[derive(Debug, Subcommand)]
pub enum SidecarCommand {
    /// List passive cues for a snow path.
    Cues {
        /// Snow path to query.
        snow_path: String,
    },
    /// Fetch the live sidecar todo queue.
    Todo,
    /// Lookup cached tree locations that reference a snow path.
    Lookup {
        /// Snow path to query.
        snow_path: String,
    },
}

/// Execute a parsed CLI invocation.
pub async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Serve(args) => run_serve(&cli.global, args).await,
        Command::Health => {
            let client = build_client(&cli.global)?;
            let (health, meta) = client.health_with_meta().await?;
            if cli.global.json {
                print_json(&health)?;
            } else {
                println!("status: {}", health.status);
                println!("version: {}", health.version);
                println!("protocols: {}", health.protocols.join(", "));
                println!("http_addr: {}", health.http_addr);
                println!("tls_addr: {:?}", health.tls_addr);
                println!("h3_port: {:?}", health.h3_port);
                println!("negotiated_protocol: {}", meta.version);
                if let Some(alt_svc) = meta.alt_svc {
                    println!("alt_svc: {alt_svc}");
                }
                println!(
                    "capabilities: checksum_sha256={} if_none_match={} if_match={}",
                    health.capabilities.checksum_sha256,
                    health.capabilities.if_none_match,
                    health.capabilities.if_match
                );
            }
            Ok(())
        }
        Command::Import(args) => run_import(&cli.global, args).await,
        Command::Derive(args) => run_derive(&cli.global, args).await,
        Command::Export(args) => run_export(&cli.global, args).await,
        Command::Flake { command } => run_flake(&cli.global, command).await,
        Command::Tree { command } => run_tree(&cli.global, command).await,
        Command::Closure { snow_path } => {
            let client = build_client(&cli.global)?;
            let snow_path = parse_snow_path(&snow_path)?;
            let closure = client.closure(&snow_path).await?;
            if cli.global.json {
                print_json(&closure)?;
            } else {
                println!("objects: {}", closure.objects.len());
                for object in &closure.objects {
                    println!("  {object}");
                }
                println!("blobs: {}", closure.blobs.len());
                for blob in &closure.blobs {
                    println!("  {blob}");
                }
            }
            Ok(())
        }
        Command::Referrers { snow_path } => {
            let client = build_client(&cli.global)?;
            let snow_path = parse_snow_path(&snow_path)?;
            let referrers = client.referrers(&snow_path).await?;
            if cli.global.json {
                print_json(&referrers)?;
            } else {
                println!("snow_path: {}", referrers.snow_path);
                for referrer in &referrers.referrers {
                    println!("  {referrer}");
                }
            }
            Ok(())
        }
        Command::Gc(args) => {
            let client = build_client(&cli.global)?;
            let report = client
                .gc_with_options(args.dry_run, args.grace_period_secs, args.allow_empty_root)
                .await?;
            if cli.global.json {
                print_json(&report)?;
            } else {
                println!("dry_run: {}", report.dry_run);
                println!("grace_period_secs: {}", report.grace_period_secs);
                println!(
                    "root_flake_generations: {:?}",
                    report.root_flake_generations
                );
                println!("marked_trees: {}", report.marked_trees);
                println!("marked_objects: {}", report.marked_objects);
                println!("marked_blobs: {}", report.marked_blobs);
                println!(
                    "skipped_grace_period: {}",
                    report.skipped_grace_period.len()
                );
                println!("deleted_keys: {}", report.deleted_keys.len());
                println!("would_delete_keys: {}", report.would_delete_keys.len());
            }
            Ok(())
        }
        Command::Verify => {
            let client = build_client(&cli.global)?;
            let report = client.scrub().await?;
            if cli.global.json {
                print_json(&report)?;
            } else {
                println!("ok: {}", report.ok);
                println!("checked_blobs: {}", report.checked_blobs);
                println!("checked_objects: {}", report.checked_objects);
                println!("checked_trees: {}", report.checked_trees);
                println!("checked_history_flakes: {}", report.checked_history_flakes);
                for item in &report.corrupted {
                    println!(
                        "corrupted {} {}: {} (expected {}, actual {})",
                        item.kind, item.key, item.error, item.expected, item.actual
                    );
                }
            }
            if !report.ok {
                return Err(anyhow!(
                    "verify detected corruption in {} item(s)",
                    report.corrupted.len()
                ));
            }
            Ok(())
        }
        Command::Sidecar { command } => match command {
            SidecarCommand::Cues { snow_path } => {
                let client = build_client(&cli.global)?;
                let snow_path = parse_snow_path(&snow_path)?;
                let cues = client.list_passive_cues(&snow_path).await?;
                if cli.global.json {
                    print_json(&cues)?;
                } else {
                    for cue in &cues {
                        println!(
                            "cue {}: snow_path={} source_host={} original_abs_path={} total_bytes={}",
                            cue.id, cue.snow_path, cue.source_host, cue.original_abs_path, cue.total_bytes
                        );
                    }
                }
                Ok(())
            }
            SidecarCommand::Todo => {
                let client = build_client(&cli.global)?;
                let todo = client.sidecar_todo().await?;
                if cli.global.json {
                    print_json(&todo)?;
                } else {
                    for snow_path in &todo.todo {
                        println!("{snow_path}");
                    }
                }
                Ok(())
            }
            SidecarCommand::Lookup { snow_path } => {
                let client = build_client(&cli.global)?;
                let snow_path = parse_snow_path(&snow_path)?;
                let locations = client.lookup_trees(&snow_path).await?;
                if cli.global.json {
                    print_json(&locations)?;
                } else {
                    for location in &locations {
                        println!(
                            "{} {} -> {}",
                            location.tree_key, location.virtual_path, location.snow_path
                        );
                    }
                }
                Ok(())
            }
        },
    }
}

async fn run_import(global: &GlobalArgs, args: ImportArgs) -> Result<()> {
    let client = build_client(global)?;
    let references = parse_references(&args.references)?;
    let options = ImportOptions {
        path: args.path,
        name: args.name,
        pin: args.pin,
        tree_id: args.tree,
        virtual_path: args.virtual_path,
        compression: args.compression.into(),
        sqlite_path: args.sqlite_path,
        references,
    };
    let result = import_path(&client, &options).await?;
    if global.json {
        print_json(&result)?;
    } else {
        println!("snow_path: {}", result.snow_path);
        println!("name: {}", result.name);
        println!("total_bytes: {}", result.total_bytes);
        println!(
            "files: {} directories: {} symlinks: {} hardlinks: {}",
            result.file_count, result.directory_count, result.symlink_count, result.hardlink_count
        );
        println!(
            "blobs: uploaded={} deduplicated={}",
            result.uploaded_blobs, result.deduplicated_blobs
        );
        if let Some(tree_key) = &result.tree_key {
            println!("tree_key: {tree_key}");
        }
        if let Some(generation) = result.flake_generation {
            println!("flake_generation: {generation}");
        }
        for warning in &result.warnings {
            eprintln!("warning: {warning}");
        }
    }
    Ok(())
}

async fn run_derive(global: &GlobalArgs, args: DeriveArgs) -> Result<()> {
    let client = build_client(global)?;
    let old_snow_path = parse_snow_path(&args.old_snow_path)?;
    let references = parse_references(&args.references)?;
    let tree_ids = if args.tree.is_empty() {
        None
    } else {
        Some(args.tree)
    };
    let options = DeriveOptions {
        name: args.name,
        tree_ids,
        references,
        sqlite_path: args.sqlite_path,
    };
    let result = derive_path(&client, &old_snow_path, &args.path, &options).await?;
    if global.json {
        print_json(&result)?;
    } else {
        println!("old_path: {}", result.old_path);
        println!("new_path: {}", result.new_path);
        println!("name: {}", result.name);
        println!("total_bytes: {}", result.total_bytes);
        println!(
            "files: {} directories: {} symlinks: {} hardlinks: {}",
            result.file_count, result.directory_count, result.symlink_count, result.hardlink_count
        );
        println!(
            "blobs: uploaded={} deduplicated={}",
            result.uploaded_blobs, result.deduplicated_blobs
        );
        println!("derived_objects: {}", result.derived_objects.len());
        for (old_path, new_path) in &result.derived_objects {
            println!("  {old_path} -> {new_path}");
        }
        println!("updated_trees: {}", result.updated_trees.len());
        for (tree_id, tree_key) in &result.updated_trees {
            println!("  {tree_id}: {tree_key}");
        }
        println!("flake_generation: {}", result.flake_generation);
        for warning in &result.warnings {
            eprintln!("warning: {warning}");
        }
    }
    Ok(())
}

async fn run_export(global: &GlobalArgs, args: ExportArgs) -> Result<()> {
    if args.snow_path.is_some() && args.tree.is_some() {
        return Err(anyhow!(
            "specify exactly one of <snow_path> or --tree, not both"
        ));
    }
    if args.snow_path.is_none() && args.tree.is_none() {
        return Err(anyhow!("specify either <snow_path> or --tree"));
    }
    if args.virtual_path.is_some() && args.tree.is_none() {
        return Err(anyhow!("--virtual-path requires --tree"));
    }
    let client = build_client(global)?;
    if let Some(tree_spec) = args.tree.as_deref() {
        let report = export_tree(
            &client,
            tree_spec,
            args.virtual_path.as_deref(),
            &args.output,
        )
        .await?;
        if global.json {
            print_json(&report)?;
        } else {
            println!("tree_key: {}", report.tree_key);
            if let Some(prefix) = &report.virtual_path_prefix {
                println!("virtual_path_prefix: {prefix}");
            }
            println!("output_dir: {}", report.output_dir.display());
            println!("entries_exported: {}", report.entries_exported);
            println!(
                "files_written: {} directories_created: {} symlinks_created: {} hardlinks_created: {} xattrs_restored: {}",
                report.files_written,
                report.directories_created,
                report.symlinks_created,
                report.hardlinks_created,
                report.xattrs_restored
            );
            for skipped in &report.unprivileged_metadata_skipped {
                eprintln!("metadata skipped: {skipped}");
            }
            for warning in &report.warnings {
                eprintln!("warning: {warning}");
            }
        }
        return Ok(());
    }
    let snow_path_text = args
        .snow_path
        .as_deref()
        .ok_or_else(|| anyhow!("specify either <snow_path> or --tree"))?;
    let snow_path = parse_snow_path(snow_path_text)?;
    let report = export_object(&client, &snow_path, &args.output).await?;
    if global.json {
        print_json(&report)?;
    } else {
        println!("snow_path: {}", report.snow_path);
        println!("output_dir: {}", report.output_dir.display());
        println!(
            "files_written: {} directories_created: {} symlinks_created: {} hardlinks_created: {} xattrs_restored: {}",
            report.files_written,
            report.directories_created,
            report.symlinks_created,
            report.hardlinks_created,
            report.xattrs_restored
        );
        for skipped in &report.unprivileged_metadata_skipped {
            eprintln!("metadata skipped: {skipped}");
        }
        for warning in &report.warnings {
            eprintln!("warning: {warning}");
        }
    }
    Ok(())
}

async fn run_flake(global: &GlobalArgs, command: FlakeCommand) -> Result<()> {
    let client = build_client(global)?;
    match command {
        FlakeCommand::Show => {
            let response = client.get_flake().await?;
            if global.json {
                print_json(&response)?;
            } else {
                println!("generation: {}", response.flake.generation);
                println!("etag: {:?}", response.etag);
                println!("pinned_trees: {}", response.flake.pinned_trees.len());
                for (tree_id, pinned) in &response.flake.pinned_trees {
                    println!("  {tree_id}: {}", pinned.tree_key);
                }
                println!("pinned_objects: {}", response.flake.pinned_objects.len());
                println!("history_entries: {}", response.flake.history.len());
            }
        }
        FlakeCommand::History => {
            let response = client.flake_history().await?;
            if global.json {
                print_json(&response)?;
            } else {
                for entry in &response.history {
                    println!(
                        "generation={} timestamp={} flake_key={}",
                        entry.generation, entry.timestamp, entry.flake_key
                    );
                }
            }
        }
        FlakeCommand::Pin { snow_path } => {
            let snow_path = parse_snow_path(&snow_path)?;
            let flake = client.get_flake().await?;
            let updated = client
                .pin_object(&snow_path, flake.flake.generation)
                .await?;
            print_flake(global, &updated)?;
        }
        FlakeCommand::Unpin { snow_path } => {
            let snow_path = parse_snow_path(&snow_path)?;
            let flake = client.get_flake().await?;
            let updated = client
                .unpin_object(&snow_path, flake.flake.generation)
                .await?;
            print_flake(global, &updated)?;
        }
        FlakeCommand::PinTree { tree_id, tree_key } => {
            let tree_key = parse_tree_key(&tree_key)?;
            let flake = client.get_flake().await?;
            let updated = client
                .pin_tree(&tree_id, flake.flake.generation, &tree_key)
                .await?;
            print_flake(global, &updated)?;
        }
        FlakeCommand::UnpinTree { tree_id } => {
            let flake = client.get_flake().await?;
            let updated = client.unpin_tree(&tree_id, flake.flake.generation).await?;
            print_flake(global, &updated)?;
        }
        FlakeCommand::Rollback { target_generation } => {
            let flake = client.get_flake().await?;
            let updated = client
                .rollback_flake(flake.flake.generation, target_generation)
                .await?;
            print_flake(global, &updated)?;
        }
    }
    Ok(())
}

fn print_flake(global: &GlobalArgs, flake: &snowstor_core::SnowFlake) -> Result<()> {
    if global.json {
        print_json(flake)?;
    } else {
        println!("generation: {}", flake.generation);
        println!("pinned_trees: {}", flake.pinned_trees.len());
        for (tree_id, pinned) in &flake.pinned_trees {
            println!("  {tree_id}: {}", pinned.tree_key);
        }
        println!("pinned_objects: {}", flake.pinned_objects.len());
        println!("history_entries: {}", flake.history.len());
    }
    Ok(())
}

async fn run_tree(global: &GlobalArgs, command: TreeCommand) -> Result<()> {
    let client = build_client(global)?;
    match command {
        TreeCommand::Show { tree_key } => {
            let tree_key = parse_tree_key(&tree_key)?;
            let tree = client.get_tree(&tree_key).await?;
            if global.json {
                print_json(&tree)?;
            } else {
                println!("id: {}", tree.header.id);
                println!("name: {}", tree.header.name);
                println!("compression: {}", tree.header.compression);
                println!("entries: {}", tree.entries.len());
                for (virtual_path, snow_path) in &tree.entries {
                    println!("  {virtual_path} -> {snow_path}");
                }
            }
        }
        TreeCommand::Diff {
            from_tree_key,
            to_tree_key,
        } => {
            let from = parse_tree_key(&from_tree_key)?;
            let to = parse_tree_key(&to_tree_key)?;
            let diff = client.diff_trees(&from, &to).await?;
            if global.json {
                print_json(&diff)?;
            } else {
                for entry in &diff.added {
                    println!("added {} -> {:?}", entry.virtual_path, entry.to);
                }
                for entry in &diff.removed {
                    println!("removed {} from {:?}", entry.virtual_path, entry.from);
                }
                for entry in &diff.modified {
                    println!(
                        "modified {}: {:?} -> {:?}",
                        entry.virtual_path, entry.from, entry.to
                    );
                }
            }
        }
        TreeCommand::List => {
            let flake = client.get_flake().await?.flake;
            if global.json {
                print_json(&flake)?;
            } else {
                println!("pinned_trees: {}", flake.pinned_trees.len());
                for (tree_id, pinned) in &flake.pinned_trees {
                    println!(
                        "  {tree_id}: {} (generation {})",
                        pinned.tree_key, pinned.generation
                    );
                }
            }
        }
        TreeCommand::Cache { tree_key } => {
            let parsed = tree_key.as_deref().map(parse_tree_key).transpose()?;
            let response = client.cache_trees(parsed.as_ref()).await?;
            if global.json {
                print_json(&response)?;
            } else {
                for key in &response.cached_tree_keys {
                    println!("{key}");
                }
            }
        }
    }
    Ok(())
}

async fn run_serve(global: &GlobalArgs, args: ServeArgs) -> Result<()> {
    let config = load_serve_config(global, &args)?;
    let s3 =
        S3ObjectStore::from_config(&config.s3).context("failed to construct S3 object store")?;
    s3.ensure_bucket()
        .await
        .context("failed to ensure configured S3 bucket exists")?;
    let capabilities = match s3.capabilities().await {
        Ok(capabilities) => Some(capabilities),
        Err(err)
            if config.s3.conditional_writes == ConditionalWriteMode::Auto
                && is_transient_capability_probe_error(&err) =>
        {
            tracing::warn!(
                error = %err,
                "transient S3 capability probe failure at startup; continuing in auto mode (will re-probe on first write)"
            );
            eprintln!(
                "warning: transient S3 capability probe failed at startup: {err}; continuing in auto mode and will re-probe on first write"
            );
            None
        }
        Err(err) => {
            return Err(anyhow::Error::new(err).context("failed to probe S3 capabilities"));
        }
    };
    if let Some(capabilities) = capabilities {
        if config.s3.conditional_writes == ConditionalWriteMode::Require
            && (!capabilities.if_none_match || !capabilities.if_match)
        {
            return Err(anyhow!(
                "conditional_writes=require but S3 server does not support required conditional writes (if_none_match={}, if_match={})",
                capabilities.if_none_match,
                capabilities.if_match
            ));
        }
        tracing::info!(?capabilities, "S3 startup capability probe");
        println!("S3 capabilities: {}", serde_json::to_string(&capabilities)?);
    }

    let sidecar = match SidecarDb::open(&config.sidecar.sqlite_path) {
        Ok(db) => Some(db),
        Err(err) => {
            tracing::warn!(
                path = %config.sidecar.sqlite_path.display(),
                error = %err,
                "failed to open sidecar SQLite database; continuing with sidecar disabled"
            );
            eprintln!(
                "warning: failed to open sidecar SQLite database at {}: {err}; continuing without sidecar",
                config.sidecar.sqlite_path.display()
            );
            None
        }
    };
    let backend: Arc<dyn ObjectStore> = Arc::new(s3);
    let store = Arc::new(SnowStore::from_config(backend, &config));
    let state = AppState::new(
        Arc::clone(&store),
        sidecar,
        "0.0.0.0:0"
            .parse()
            .context("invalid placeholder bind address")?,
        None,
        None,
    )
    .with_limits(
        config.server.max_json_body_bytes,
        config.server.max_blob_bytes,
        config.server.request_timeout_secs,
    );
    let bind_config = ServerBindConfig {
        http_bind: config.server.http_bind.clone(),
        tls_bind: Some(config.server.tls_bind.clone()),
        tls_cert_path: config.server.tls_cert_path.clone(),
        tls_key_path: config.server.tls_key_path.clone(),
        enable_h3: true,
    };
    let server = RunningServer::start(state, bind_config)
        .await
        .context("failed to start SnowStor server")?;
    tracing::info!(
        http_addr = %server.http_addr,
        tls_addr = ?server.tls_addr,
        h3_addr = ?server.h3_addr,
        "SnowStor server listening"
    );
    println!(
        "SnowStor server listening: http={} tls={:?} h3={:?}",
        server.http_addr, server.tls_addr, server.h3_addr
    );
    wait_for_shutdown_signal().await;
    server.shutdown().await;
    Ok(())
}

fn is_transient_capability_probe_error(err: &StorageError) -> bool {
    match err {
        StorageError::Http(_) => true,
        StorageError::S3Status { status, .. } => *status >= 500 || *status == 408 || *status == 429,
        _ => false,
    }
}

async fn wait_for_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

fn build_client(global: &GlobalArgs) -> Result<SnowClient> {
    let mut config = ClientConfig::new(global.endpoint.clone())
        .with_protocol(global.protocol)
        .with_insecure_skip_verify(global.insecure);
    if let Some(path) = &global.ca_cert {
        let pem = std::fs::read(path)
            .with_context(|| format!("failed to read CA certificate {}", path.display()))?;
        config = config.with_ca_cert_pem(pem);
    }
    SnowClient::new(config).context("failed to build SnowStor client")
}

fn parse_references(specs: &[String]) -> Result<BTreeMap<String, SnowPath>> {
    let mut references = BTreeMap::new();
    for spec in specs {
        let (relative_path, snow_path_text) = spec.split_once('=').ok_or_else(|| {
            anyhow!("invalid --reference `{spec}`: expected `<rel_path>=<snow_path>`")
        })?;
        validate_relative_path(relative_path)
            .with_context(|| format!("invalid --reference relative path `{relative_path}`"))?;
        let snow_path = parse_snow_path(snow_path_text)
            .with_context(|| format!("invalid --reference snow path `{snow_path_text}`"))?;
        if references
            .insert(relative_path.to_string(), snow_path)
            .is_some()
        {
            return Err(anyhow!(
                "duplicate --reference relative path `{relative_path}`"
            ));
        }
    }
    Ok(references)
}

fn parse_snow_path(value: &str) -> Result<SnowPath> {
    SnowPath::parse(value).with_context(|| format!("invalid snow path `{value}`"))
}

fn parse_tree_key(value: &str) -> Result<TreeKey> {
    TreeKey::parse(value).with_context(|| format!("invalid tree key `{value}`"))
}

fn print_json<T: Serialize>(value: &T) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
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
    fn serve_cli_flags_override_env_and_toml_before_validation() {
        let _guard = ENV_LOCK.lock().unwrap();
        clear_env();

        let toml_path = std::env::temp_dir().join(format!(
            "snowstor-cli-serve-precedence-{}.toml",
            std::process::id()
        ));
        std::fs::write(
            &toml_path,
            r#"
[s3]
endpoint = "http://toml.test:8333"
bucket = "toml-bucket"
region = "toml-region"
conditional_writes = "require"

[gc]
grace_period_secs = 99

[flake]
history_retention = 5

[sidecar]
sqlite_path = "/tmp/toml-sidecar.sqlite"
"#,
        )
        .expect("write TOML config");
        let toml_path_text = toml_path.to_str().expect("toml path UTF-8").to_string();

        // Invalid env values for fields supplied on the CLI must be skipped
        // entirely rather than failing validation.
        std::env::set_var("SNOWSTOR_S3_ENDPOINT", "http://user:pass@host:8333");
        std::env::set_var("SNOWSTOR_S3_BUCKET", "env-bucket");
        std::env::set_var("SNOWSTOR_S3_REGION", "env-region");
        std::env::set_var("SNOWSTOR_S3_CONDITIONAL_WRITES", "sometimes");
        std::env::set_var("SNOWSTOR_GC_GRACE_PERIOD_SECS", "not-a-number");
        std::env::set_var("SNOWSTOR_FLAKE_HISTORY_RETENTION", "-1");
        std::env::set_var("SNOWSTOR_SQLITE_PATH", "/env/sidecar.sqlite");

        let cli = Cli::try_parse_from([
            "snow",
            "--config",
            toml_path_text.as_str(),
            "serve",
            "--s3-endpoint",
            "http://127.0.0.1:9333",
            "--s3-bucket",
            "cli-bucket",
            "--conditional-writes",
            "off",
            "--http-bind",
            "127.0.0.1:18080",
            "--tls-bind",
            "127.0.0.1:18443",
            "--tls-cert-path",
            "/cli/cert.pem",
            "--tls-key-path",
            "/cli/key.pem",
            "--gc-grace-period-secs",
            "42",
            "--flake-history-retention",
            "7",
            "--sqlite-path",
            "/cli/sidecar.sqlite",
        ])
        .expect("parse serve with CLI overrides");
        let Command::Serve(serve) = cli.command else {
            panic!("expected serve subcommand");
        };
        let config = load_serve_config(&cli.global, &serve).expect("load serve config");
        assert_eq!(config.s3.endpoint, "http://127.0.0.1:9333");
        assert_eq!(config.s3.bucket, "cli-bucket");
        // Not overridden by CLI: environment variable beats TOML.
        assert_eq!(config.s3.region, "env-region");
        assert_eq!(config.s3.conditional_writes, ConditionalWriteMode::Off);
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

        let _ = std::fs::remove_file(&toml_path);
        clear_env();
    }

    #[test]
    fn serve_rejects_s3_credential_flags() {
        for flag in ["--s3-access-key", "--s3-secret-key"] {
            let parsed = Cli::try_parse_from(["snow", "serve", flag, "dummy"]);
            assert!(parsed.is_err(), "`snow serve {flag}` must be rejected");
        }
        let mut cmd = Cli::command();
        let serve = cmd
            .find_subcommand_mut("serve")
            .expect("serve subcommand exists");
        let help = serve.render_help().to_string();
        assert!(!help.contains("s3-access-key"));
        assert!(!help.contains("s3-secret-key"));
    }
}
