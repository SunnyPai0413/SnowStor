//! Clap CLI definitions and command execution for the `snow` binary.

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use chrono::{Duration as ChronoDuration, Utc};
use clap::{Args, Parser, Subcommand};
use snowstor_core::{AppConfig, CliConfigOverrides, EntityKind};
use snowstor_db::{AiSemanticInput, AiSemanticStatus, MetaDb};
use snowstor_storage::{GcOptions, LocalFsBlobStore, LocalIngestOptions};

use crate::fs_ops::export_tree;
use crate::ingest::{
    compute_sha256_file, entity_meta_from_metadata, ingest_all, ingest_all_with_stop, IngestReport,
};
use crate::materialize::{materialize, materialize_all, MaterializeReport};

/// SnowStor command-line interface.
#[derive(Debug, Parser)]
#[command(name = "snow", version, about = "SnowStor local ingestion engine")]
pub struct Cli {
    /// Global flags accepted by every subcommand.
    #[command(flatten)]
    pub global: GlobalArgs,
    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: Command,
}

/// Global flags and non-sensitive configuration overrides.
#[derive(Debug, Clone, Args)]
pub struct GlobalArgs {
    /// Path to a TOML configuration file.
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,
    /// Override `[paths].data_root`.
    #[arg(long = "data-root", global = true, value_name = "PATH")]
    pub data_root: Option<PathBuf>,
    /// Override `[paths].sqlite_path`.
    #[arg(long = "sqlite-path", global = true, value_name = "PATH")]
    pub sqlite_path: Option<PathBuf>,
    /// Override `[ai].sqlite_vec_path`.
    #[arg(long = "sqlite-vec-path", global = true, value_name = "PATH")]
    pub sqlite_vec_path: Option<PathBuf>,
    /// Override `[gc].enabled`.
    #[arg(
        long = "gc-enabled",
        global = true,
        value_name = "BOOL",
        value_parser = parse_bool_arg
    )]
    pub gc_enabled: Option<bool>,
    /// Override `[gc].orphan_grace_secs`.
    #[arg(long = "orphan-grace-secs", global = true, value_name = "SECS")]
    pub orphan_grace_secs: Option<u64>,
    /// Override `[gc].staging_grace_secs`.
    #[arg(long = "staging-grace-secs", global = true, value_name = "SECS")]
    pub staging_grace_secs: Option<u64>,
}

impl GlobalArgs {
    fn overrides(&self) -> CliConfigOverrides {
        CliConfigOverrides {
            data_root: self.data_root.clone(),
            sqlite_path: self.sqlite_path.clone(),
            orphan_grace_secs: self.orphan_grace_secs,
            staging_grace_secs: self.staging_grace_secs,
            gc_enabled: self.gc_enabled,
            sqlite_vec_path: self.sqlite_vec_path.clone(),
        }
    }
}

fn parse_bool_arg(value: &str) -> Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(format!("invalid boolean value: {value}")),
    }
}

/// Top-level `snow` subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Initialize or migrate the authoritative SQLite schema.
    Migrate,
    /// Scan every configured source once and ingest new entries.
    Ingest,
    /// Poll configured sources and ingest new entries until Ctrl+C.
    Watch,
    /// Export a whole tree or subtree to a local directory.
    Export(ExportArgs),
    /// Incrementally project trees into `<data_root>/views/` as hardlinks.
    Materialize(MaterializeArgs),
    /// Manage read-only trees and tree entries.
    Tree(TreeArgs),
    /// Inspect and manage entities and entity relations.
    Entity(EntityArgs),
    /// Run explicit Mark-and-Sweep GC.
    Gc(GcArgs),
    /// FTS5 semantic full-text search.
    Search(SearchArgs),
    /// Manage AI semantic records and externally supplied embeddings.
    Ai(AiArgs),
}

/// Arguments for `snow export`.
#[derive(Debug, Args)]
pub struct ExportArgs {
    /// Tree name to export.
    #[arg(long)]
    pub tree: String,
    /// Optional subtree root virtual path.
    #[arg(long = "virtual-path", value_name = "PATH")]
    pub virtual_path: Option<String>,
    /// Destination directory.
    #[arg(long, value_name = "DIR")]
    pub dest: PathBuf,
}

/// Arguments for `snow materialize`.
#[derive(Debug, Args)]
pub struct MaterializeArgs {
    /// Tree name to materialize; omit to materialize all trees and clean
    /// deleted-tree views.
    #[arg(long, value_name = "NAME")]
    pub tree: Option<String>,
    /// Compute statistics without changing the filesystem.
    #[arg(long = "dry-run")]
    pub dry_run: bool,
}

/// Arguments for `snow tree ...`.
#[derive(Debug, Args)]
pub struct TreeArgs {
    /// Tree subcommand.
    #[command(subcommand)]
    pub command: TreeCommand,
}

/// Tree subcommands.
#[derive(Debug, Subcommand)]
pub enum TreeCommand {
    /// Create a read-only tree.
    Create {
        /// Validated tree name.
        name: String,
    },
    /// List all trees.
    List,
    /// List entries in a tree or under a virtual path.
    Ls {
        /// Tree name.
        name: String,
        /// Optional virtual path prefix.
        virtual_path: Option<String>,
    },
    /// Mount an entity (or an empty directory) at a virtual path.
    Mount {
        /// Tree name.
        tree: String,
        /// Virtual path to create or update.
        virtual_path: String,
        /// Entity id; omit or pass `-`/`null`/`none`/`empty` for an empty directory.
        entity_id: Option<String>,
    },
    /// Remove one tree entry without deleting the entity or blob.
    RmEntry {
        /// Tree name.
        tree: String,
        /// Virtual path to remove.
        virtual_path: String,
    },
}

/// Arguments for `snow entity ...`.
#[derive(Debug, Args)]
pub struct EntityArgs {
    /// Entity subcommand.
    #[command(subcommand)]
    pub command: EntityCommand,
}

/// Entity subcommands.
#[derive(Debug, Subcommand)]
pub enum EntityCommand {
    /// Show entity details and versions.
    Get {
        /// Entity id.
        id: String,
    },
    /// Update entity metadata while preserving unspecified fields.
    Update(EntityUpdateArgs),
    /// Replace a file entity's blob and append a new version.
    Replace {
        /// Entity id.
        id: String,
        /// New source file (never modified, chmodded, or deleted).
        source_file: PathBuf,
    },
    /// List historical versions of an entity.
    Versions {
        /// Entity id.
        id: String,
    },
    /// Add an entity relation (cycle checked in one transaction).
    Link {
        /// Parent entity id.
        parent_id: String,
        /// Child entity id.
        child_id: String,
        /// Optional relation label.
        rel_name: Option<String>,
    },
    /// Remove an entity relation.
    Unlink {
        /// Parent entity id.
        parent_id: String,
        /// Child entity id.
        child_id: String,
    },
    /// List relations involving an entity.
    Relations {
        /// Entity id.
        id: String,
    },
}

/// Arguments for `snow entity update`.
#[derive(Debug, Args)]
pub struct EntityUpdateArgs {
    /// Entity id.
    pub id: String,
    /// New Unix mode (octal, e.g. `644` or `0o644`).
    #[arg(long)]
    pub mode: Option<String>,
    /// New RFC 3339 modification time.
    #[arg(long)]
    pub mtime: Option<String>,
    /// New owning user id.
    #[arg(long)]
    pub uid: Option<u32>,
    /// New owning group id.
    #[arg(long)]
    pub gid: Option<u32>,
    /// New symlink target (symlink entities only).
    #[arg(long = "symlink-target")]
    pub symlink_target: Option<String>,
}

/// Arguments for `snow gc`.
#[derive(Debug, Args)]
pub struct GcArgs {
    /// Also prune orphan entities older than the orphan grace period.
    #[arg(long = "prune-orphans")]
    pub prune_orphans: bool,
    /// Blob orphan grace period in seconds (overrides `[gc].orphan_grace_secs`).
    #[arg(long = "grace-secs", value_name = "SECS")]
    pub grace_secs: Option<u64>,
    /// Orphan entity grace period in seconds (overrides `[gc].orphan_grace_secs`).
    #[arg(long = "orphan-grace-secs", value_name = "SECS")]
    pub orphan_grace_secs: Option<u64>,
    /// Report candidates without deleting anything.
    #[arg(long = "dry-run")]
    pub dry_run: bool,
}

/// Arguments for `snow search`.
#[derive(Debug, Args)]
pub struct SearchArgs {
    /// FTS5 query text.
    pub query: String,
    /// Result limit (default 50, clamped to 1..=200).
    #[arg(long)]
    pub limit: Option<usize>,
}

/// Arguments for `snow ai ...`.
#[derive(Debug, Args)]
pub struct AiArgs {
    /// AI subcommand.
    #[command(subcommand)]
    pub command: AiCommand,
}

/// AI subcommands.
#[derive(Debug, Subcommand)]
pub enum AiCommand {
    /// List semantic records with status `pending`.
    Pending,
    /// Insert or update an entity's AI semantic record.
    Set(AiSetArgs),
    /// Delete an entity's AI semantic record.
    Clear {
        /// Entity id.
        entity_id: String,
    },
    /// Import an externally computed embedding vector for an entity.
    SetVec {
        /// Entity id.
        #[arg(long = "entity", value_name = "ENTITY_ID")]
        entity: String,
        /// Embedding model identifier.
        #[arg(long = "model", value_name = "MODEL")]
        model: String,
        /// Vector as a JSON array of numbers.
        #[arg(
            long = "vec",
            value_name = "JSON",
            conflicts_with = "file",
            required_unless_present = "file"
        )]
        vec: Option<String>,
        /// Path to a JSON file containing an array of numbers.
        #[arg(
            long = "file",
            value_name = "PATH",
            conflicts_with = "vec",
            required_unless_present = "vec"
        )]
        file: Option<PathBuf>,
    },
    /// Vector similarity search using `sqlite-vec` or exact cosine.
    VecSearch {
        /// Query vector as a JSON array of numbers.
        #[arg(
            long = "vec",
            value_name = "JSON",
            conflicts_with = "file",
            required_unless_present = "file"
        )]
        vec: Option<String>,
        /// Path to a JSON file containing the query vector.
        #[arg(
            long = "file",
            value_name = "PATH",
            conflicts_with = "vec",
            required_unless_present = "vec"
        )]
        file: Option<PathBuf>,
        /// Result limit (default 50, clamped to 1..=200).
        #[arg(long)]
        limit: Option<usize>,
    },
}

/// Arguments for `snow ai set`.
#[derive(Debug, Args)]
pub struct AiSetArgs {
    /// Entity id.
    pub entity_id: String,
    /// Semantic description.
    #[arg(long)]
    pub description: Option<String>,
    /// Tags as a comma-separated list or a JSON string array.
    #[arg(long)]
    pub tags: Option<String>,
    /// Additional single tag (repeatable).
    #[arg(long = "tag")]
    pub tag: Vec<String>,
    /// Semantic status (`pending`, `done`, or `ignored`).
    #[arg(long)]
    pub status: Option<String>,
    /// Model identifier.
    #[arg(long)]
    pub model: Option<String>,
}

/// Execute a parsed CLI command.
pub async fn run(cli: Cli) -> Result<()> {
    let config = load_config(&cli.global)?;
    match cli.command {
        Command::Migrate => run_migrate(&config),
        Command::Ingest => run_ingest(&config).await,
        Command::Watch => run_watch(&config).await,
        Command::Export(args) => run_export(&config, args).await,
        Command::Materialize(args) => run_materialize(&config, args),
        Command::Tree(args) => run_tree(&config, args),
        Command::Entity(args) => run_entity(&config, args).await,
        Command::Gc(args) => run_gc(&config, args),
        Command::Search(args) => run_search(&config, args),
        Command::Ai(args) => run_ai(&config, args),
    }
}

fn load_config(global: &GlobalArgs) -> Result<AppConfig> {
    let overrides = global.overrides();
    AppConfig::load_with_overrides(global.config.as_deref(), &overrides)
        .map_err(|err| anyhow!("failed to load configuration: {err}"))
}

fn open_db(config: &AppConfig) -> Result<MetaDb> {
    let db = MetaDb::open_with_vec_extension(
        &config.paths.sqlite_path,
        config.ai.sqlite_vec_path.as_deref(),
    )
    .with_context(|| {
        format!(
            "failed to open SQLite catalog database at {}",
            config.paths.sqlite_path.display()
        )
    })?;
    if let Some(warning) = db.extension_warning() {
        eprintln!("warning: {warning}");
    }
    Ok(db)
}

fn open_store(config: &AppConfig) -> Result<LocalFsBlobStore> {
    LocalFsBlobStore::new(&config.paths.data_root).with_context(|| {
        format!(
            "failed to open local blob store at {}",
            config.paths.data_root.display()
        )
    })
}

fn run_migrate(config: &AppConfig) -> Result<()> {
    let db = open_db(config)?;
    let version = db.schema_version()?;
    println!("schema_version: {version}");
    Ok(())
}

fn print_ingest_report(report: &IngestReport) {
    if report.sources.is_empty() {
        println!("no sources configured");
        return;
    }
    for source in &report.sources {
        println!(
            "source {} (tree {}): files={} symlinks={} directories={} batches={} syncfs={} transactions={} skipped_cooldown={} skipped_unchanged={} skipped_unchanged_entries={} skipped_ignored={}",
            source.source_id,
            source.tree,
            source.files_ingested,
            source.symlinks_ingested,
            source.directories_ingested,
            source.batches,
            source.syncfs_calls,
            source.transactions,
            source.skipped_cooldown,
            source.skipped_unchanged,
            source.skipped_unchanged_entries,
            source.skipped_ignored,
        );
    }
}

async fn run_ingest(config: &AppConfig) -> Result<()> {
    let db = open_db(config)?;
    let store = open_store(config)?;
    let report = ingest_all(config, &db, &store).await?;
    print_ingest_report(&report);
    Ok(())
}

async fn run_watch(config: &AppConfig) -> Result<()> {
    let db = open_db(config)?;
    let store = open_store(config)?;
    let interval = Duration::from_secs(config.ingest.poll_interval_secs);
    let stop_flag = Arc::new(AtomicBool::new(false));
    let mut ctrl_c = Box::pin(tokio::signal::ctrl_c());

    loop {
        let mut stopping = stop_flag.load(Ordering::SeqCst);
        let pass = ingest_all_with_stop(config, &db, &store, Some(stop_flag.as_ref()));
        tokio::pin!(pass);
        let report = loop {
            tokio::select! {
                result = &mut pass => break result?,
                _ = &mut ctrl_c, if !stopping => {
                    stopping = true;
                    stop_flag.store(true, Ordering::SeqCst);
                }
            }
        };
        print_ingest_report(&report);
        if stopping {
            break;
        }
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = &mut ctrl_c, if !stopping => { break; }
        }
    }
    Ok(())
}

async fn run_export(config: &AppConfig, args: ExportArgs) -> Result<()> {
    let db = open_db(config)?;
    let store = open_store(config)?;
    let report = export_tree(
        &db,
        &store,
        &args.tree,
        args.virtual_path.as_deref(),
        &args.dest,
    )
    .await?;
    println!(
        "exported: files={} directories={} symlinks={} empty_directories={}",
        report.files_written,
        report.directories_created,
        report.symlinks_created,
        report.empty_directories_created
    );
    Ok(())
}

fn print_materialize_report(report: &MaterializeReport, dry_run: bool) {
    println!(
        "materialize dry_run={} linked={} unchanged={} unlinked={} dirs_created={} dirs_removed={} symlinks_updated={}",
        dry_run,
        report.linked,
        report.unchanged,
        report.unlinked,
        report.dirs_created,
        report.dirs_removed,
        report.symlinks_updated
    );
}

fn run_materialize(config: &AppConfig, args: MaterializeArgs) -> Result<()> {
    let db = open_db(config)?;
    let store = open_store(config)?;
    let report = materialize(&db, &store, args.tree.as_deref(), args.dry_run)
        .context("incremental materialize failed")?;
    print_materialize_report(&report, args.dry_run);
    Ok(())
}

fn run_tree(config: &AppConfig, args: TreeArgs) -> Result<()> {
    let db = open_db(config)?;
    match args.command {
        TreeCommand::Create { name } => {
            let tree = db.create_tree(&name)?;
            println!("created tree {} (id={})", tree.name, tree.id);
        }
        TreeCommand::List => {
            for tree in db.list_trees()? {
                println!(
                    "{}\t{}\t{}",
                    tree.name,
                    tree.id,
                    tree.created_at.to_rfc3339()
                );
            }
        }
        TreeCommand::Ls { name, virtual_path } => {
            let entries = db.list_tree_entries_with_prefix(&name, virtual_path.as_deref())?;
            for entry in entries {
                let (entity_id, kind) = match entry.entity_id.as_deref() {
                    Some(id) => {
                        let kind = db
                            .get_entity(id)?
                            .map(|entity| entity.kind.as_str())
                            .unwrap_or("missing");
                        (id, kind)
                    }
                    None => ("-", "empty-dir"),
                };
                println!("{}\t{}\t{}", entry.virtual_path, entity_id, kind);
            }
        }
        TreeCommand::Mount {
            tree,
            virtual_path,
            entity_id,
        } => {
            let entity_id = match entity_id.as_deref() {
                None => None,
                Some("-") | Some("null") | Some("none") | Some("empty") | Some("") => None,
                Some(id) => Some(id),
            };
            let entry = db.set_tree_entry(&tree, &virtual_path, entity_id)?;
            println!(
                "mounted {}/{} -> {}",
                tree,
                entry.virtual_path,
                entry.entity_id.as_deref().unwrap_or("NULL")
            );
        }
        TreeCommand::RmEntry { tree, virtual_path } => {
            let removed = db.remove_tree_entry(&tree, &virtual_path)?;
            if removed {
                println!("removed {}/{}", tree, virtual_path);
            } else {
                println!("not found: {}/{}", tree, virtual_path);
            }
        }
    }
    Ok(())
}

fn parse_octal_mode(raw: &str) -> Result<u32> {
    let trimmed = raw.trim();
    let digits = trimmed
        .strip_prefix("0o")
        .or_else(|| trimmed.strip_prefix("0O"))
        .unwrap_or(trimmed);
    let mode =
        u32::from_str_radix(digits, 8).map_err(|_| anyhow!("invalid octal mode: {raw:?}"))?;
    if mode > 0o7777 {
        bail!("mode out of range (0..=0o7777): {raw:?}");
    }
    Ok(mode)
}

async fn run_entity(config: &AppConfig, args: EntityArgs) -> Result<()> {
    let db = open_db(config)?;
    match args.command {
        EntityCommand::Get { id } => {
            let entity = db
                .get_entity(&id)?
                .ok_or_else(|| anyhow!("entity not found: {id}"))?;
            let versions = db.list_entity_versions(&id)?;
            println!("id: {}", entity.id);
            println!("kind: {}", entity.kind);
            println!(
                "blob_hash: {}",
                entity
                    .blob_hash
                    .as_ref()
                    .map(|hash| hash.as_str())
                    .unwrap_or("-")
            );
            println!("meta_json: {}", entity.meta_json);
            println!(
                "versions: {}",
                versions
                    .iter()
                    .map(|version| version.version.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            );
            println!("created_at: {}", entity.created_at.to_rfc3339());
            println!("updated_at: {}", entity.updated_at.to_rfc3339());
        }
        EntityCommand::Update(args) => {
            let entity = db
                .get_entity(&args.id)?
                .ok_or_else(|| anyhow!("entity not found: {}", args.id))?;
            let mut meta = entity.meta.clone();
            if let Some(mode) = &args.mode {
                meta.mode = parse_octal_mode(mode)?;
            }
            if let Some(mtime) = args.mtime {
                meta.mtime = mtime;
            }
            if let Some(uid) = args.uid {
                meta.uid = Some(uid);
            }
            if let Some(gid) = args.gid {
                meta.gid = Some(gid);
            }
            if let Some(target) = args.symlink_target {
                meta.symlink_target = Some(target);
            }
            meta.validate(entity.kind)?;
            let meta_json = meta.to_json()?;
            let updated = db.update_entity_meta(&args.id, &meta_json)?;
            println!(
                "updated entity {}: meta_json={}",
                updated.id, updated.meta_json
            );
        }
        EntityCommand::Replace { id, source_file } => {
            let entity = db
                .get_entity(&id)?
                .ok_or_else(|| anyhow!("entity not found: {id}"))?;
            if entity.kind != EntityKind::File {
                bail!("entity {id} is not a file entity");
            }
            let metadata = fs::symlink_metadata(&source_file)
                .with_context(|| format!("failed to stat source file {}", source_file.display()))?;
            if !metadata.file_type().is_file() {
                bail!(
                    "source file {} must be a regular file (symlinks are not followed)",
                    source_file.display()
                );
            }
            let (hash, size) = compute_sha256_file(&source_file).await?;
            let store = open_store(config)?;
            store
                .ingest_local_file(&hash, &source_file, LocalIngestOptions::reflink_or_copy())
                .await
                .with_context(|| {
                    format!(
                        "failed to ingest replacement blob from {}",
                        source_file.display()
                    )
                })?;
            store
                .sync_filesystem()
                .context("syncfs failed after replacement blob ingest")?;
            let meta = entity_meta_from_metadata(&metadata, None);
            meta.validate(EntityKind::File)?;
            let meta_json = meta.to_json()?;
            let version = db.replace_entity_blob(&id, &hash, size, &meta_json)?;
            println!(
                "replaced entity {} with {} (version {}, size {})",
                version.entity_id, version.blob_hash, version.version, size
            );
        }
        EntityCommand::Versions { id } => {
            if db.get_entity(&id)?.is_none() {
                bail!("entity not found: {id}");
            }
            for version in db.list_entity_versions(&id)? {
                println!(
                    "{}\t{}\t{}",
                    version.version,
                    version.blob_hash,
                    version.created_at.to_rfc3339()
                );
            }
        }
        EntityCommand::Link {
            parent_id,
            child_id,
            rel_name,
        } => {
            let rel_name = rel_name.unwrap_or_else(|| "link".to_string());
            let relation = db.add_entity_relation(&parent_id, &child_id, &rel_name)?;
            println!(
                "linked {} -> {} [{}]",
                relation.parent_id, relation.child_id, relation.rel_name
            );
        }
        EntityCommand::Unlink {
            parent_id,
            child_id,
        } => {
            let removed = db.remove_entity_relation(&parent_id, &child_id)?;
            if removed {
                println!("unlinked {parent_id} -> {child_id}");
            } else {
                println!("relation not found: {parent_id} -> {child_id}");
            }
        }
        EntityCommand::Relations { id } => {
            if db.get_entity(&id)?.is_none() {
                bail!("entity not found: {id}");
            }
            for relation in db.list_entity_relations(&id)? {
                println!(
                    "{}\t{}\t{}",
                    relation.parent_id, relation.child_id, relation.rel_name
                );
            }
        }
    }
    Ok(())
}

fn run_gc(config: &AppConfig, args: GcArgs) -> Result<()> {
    if !config.gc.enabled {
        println!("gc skipped: disabled by configuration ([gc].enabled = false)");
        return Ok(());
    }
    let db = open_db(config)?;
    let store = open_store(config)?;
    let now = Utc::now();
    // Project every tree (and clean deleted-tree views) before GC so stale
    // hardlinks under views/ are removed before blobs are deleted. A failure
    // here aborts GC before any blob is touched.
    let materialize_report = materialize_all(&db, &store, args.dry_run)
        .context("pre-GC incremental materialize failed; aborting gc before deleting blobs or pruning orphans")?;
    print_materialize_report(&materialize_report, args.dry_run);
    let mut orphan_report = None;
    if args.prune_orphans {
        let grace_secs = args
            .orphan_grace_secs
            .unwrap_or(config.gc.orphan_grace_secs);
        let grace = ChronoDuration::seconds(i64::try_from(grace_secs).unwrap_or(i64::MAX));
        let report = db.gc_orphan_entities(!args.dry_run, now, grace)?;
        orphan_report = Some(report);
    }

    let active = db.active_blob_hashes()?;
    let file_grace_secs = args.grace_secs.unwrap_or(config.gc.orphan_grace_secs);
    let options = GcOptions::new(file_grace_secs)
        .with_staging_grace_secs(config.gc.staging_grace_secs)
        .with_dry_run(args.dry_run)
        .with_now(now);
    let report = store
        .run_gc(active.iter(), options)
        .context("filesystem blob GC failed")?;
    println!(
        "gc dry_run={} active_blobs={} deleted={} would_delete={} protected={} skipped={}",
        report.dry_run,
        report.active_blobs,
        report.deleted.len(),
        report.would_delete.len(),
        report.protected.len(),
        report.skipped.len()
    );
    for path in &report.deleted {
        println!("deleted: {path}");
    }
    for path in &report.would_delete {
        println!("would_delete: {path}");
    }
    for path in &report.protected {
        println!("protected: {path}");
    }
    if let Some(orphans) = orphan_report {
        println!(
            "orphans: total={} eligible={} pruned={}",
            orphans.total_orphans, orphans.eligible_orphans, orphans.pruned_entities
        );
    }
    Ok(())
}

fn run_search(config: &AppConfig, args: SearchArgs) -> Result<()> {
    let db = open_db(config)?;
    let result = db.search_semantics(&args.query, args.limit)?;
    println!("limit: {}", result.limit);
    for hit in result.results {
        println!(
            "{}\t{}\t{}\t{}\t{}",
            hit.entity_id,
            hit.status.as_str(),
            hit.model.as_deref().unwrap_or("-"),
            hit.description.as_deref().unwrap_or(""),
            hit.tags_json.as_deref().unwrap_or("[]")
        );
    }
    Ok(())
}

fn load_vector_arg(vec_json: Option<&str>, vec_file: Option<&PathBuf>) -> Result<Vec<f32>> {
    let raw = match (vec_json, vec_file) {
        (Some(json), None) => json.to_string(),
        (None, Some(path)) => fs::read_to_string(path)
            .with_context(|| format!("failed to read vector file {}", path.display()))?,
        (Some(_), Some(_)) => bail!("specify exactly one of --vec or --file"),
        (None, None) => bail!("one of --vec or --file is required"),
    };
    let vector: Vec<f32> = serde_json::from_str(&raw)
        .with_context(|| "invalid vector JSON: expected an array of numbers")?;
    Ok(vector)
}

fn parse_tags(tags: Option<&str>, extra_tags: &[String]) -> Result<Option<String>> {
    if tags.is_none() && extra_tags.is_empty() {
        return Ok(None);
    }
    let mut list: Vec<String> = Vec::new();
    if let Some(raw) = tags {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            if trimmed.starts_with('[') {
                let parsed: Vec<String> = serde_json::from_str(trimmed)
                    .with_context(|| format!("invalid JSON tags array: {raw:?}"))?;
                list.extend(parsed);
            } else {
                for part in trimmed.split(',') {
                    let tag = part.trim();
                    if !tag.is_empty() {
                        list.push(tag.to_string());
                    }
                }
            }
        }
    }
    for tag in extra_tags {
        let tag = tag.trim();
        if !tag.is_empty() {
            list.push(tag.to_string());
        }
    }
    Ok(Some(serde_json::to_string(&list)?))
}

fn run_ai(config: &AppConfig, args: AiArgs) -> Result<()> {
    let db = open_db(config)?;
    match args.command {
        AiCommand::Pending => {
            for record in db.list_ai_pending()? {
                println!(
                    "{}\t{}\t{}\t{}\t{}",
                    record.entity_id,
                    record.status.as_str(),
                    record.model.as_deref().unwrap_or("-"),
                    record.description.as_deref().unwrap_or(""),
                    record.tags_json.as_deref().unwrap_or("[]")
                );
            }
        }
        AiCommand::Set(args) => {
            let existing = db.get_ai_semantic(&args.entity_id)?;
            let parsed_tags = parse_tags(args.tags.as_deref(), &args.tag)?;
            let description = match args.description {
                Some(value) => Some(value),
                None => existing
                    .as_ref()
                    .and_then(|record| record.description.clone()),
            };
            let tags_json = match parsed_tags {
                Some(value) => Some(value),
                None => existing
                    .as_ref()
                    .and_then(|record| record.tags_json.clone()),
            };
            let status = match args.status.as_deref() {
                Some(raw) => raw
                    .parse::<AiSemanticStatus>()
                    .map_err(|err| anyhow!("{err}"))?,
                None => existing
                    .as_ref()
                    .map(|record| record.status)
                    .unwrap_or(AiSemanticStatus::Pending),
            };
            let model = match args.model {
                Some(value) => Some(value),
                None => existing.as_ref().and_then(|record| record.model.clone()),
            };
            let input = AiSemanticInput {
                entity_id: args.entity_id.clone(),
                description,
                tags_json,
                status,
                model,
            };
            let record = db.upsert_ai_semantic(&input)?;
            println!(
                "set ai semantic for {}: status={} tags_json={}",
                record.entity_id,
                record.status.as_str(),
                record.tags_json.as_deref().unwrap_or("[]")
            );
        }
        AiCommand::Clear { entity_id } => {
            let removed = db.delete_ai_semantic(&entity_id)?;
            println!("cleared ai semantic for {entity_id}: {removed}");
        }
        AiCommand::SetVec {
            entity,
            model,
            vec,
            file,
        } => {
            let embedding = load_vector_arg(vec.as_deref(), file.as_ref())?;
            let record = db.store_embedding(&entity, &model, &embedding)?;
            println!(
                "set-vec {}: model={} dim={}",
                record.entity_id, record.model, record.dim
            );
        }
        AiCommand::VecSearch { vec, file, limit } => {
            let query = load_vector_arg(vec.as_deref(), file.as_ref())?;
            let result = db.search_vector(&query, limit)?;
            println!("limit: {}", result.limit);
            println!("backend: {}", result.backend);
            for hit in result.results {
                println!(
                    "{}\t{:.6}\t{}\t{}",
                    hit.entity_id,
                    hit.score,
                    hit.description.as_deref().unwrap_or(""),
                    hit.tags_json.as_deref().unwrap_or("[]")
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_rejects_removed_serve_subcommand_and_http_bind_flag() {
        assert!(Cli::try_parse_from(["snow", "serve"]).is_err());
        assert!(Cli::try_parse_from(["snow", "--http-bind", "127.0.0.1:0", "migrate"]).is_err());
        assert!(Cli::try_parse_from(["snow", "migrate"]).is_ok());
    }
}
