//! Clap CLI definitions and command dispatch for the `snow` binary.
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::{Duration as ChronoDuration, Utc};
use clap::{Args, Parser, Subcommand};

use crate::config::AppConfig;
use crate::db::MetaDb;
use crate::export::export_tree;
use crate::fs::BlobStore;
use crate::gc::{run_gc_with_db, GcOptions};
use crate::ingest::{ingest_all, ingest_all_with_stop, IngestReport};
use crate::materialize::{materialize, materialize_all, MaterializeReport};

mod commands;

#[derive(Debug, Parser)]
#[command(name = "snow", version, about = "SnowStor local ingestion engine")]
pub struct Cli {
    #[command(flatten)]
    pub global: GlobalArgs,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Clone, Args)]
pub struct GlobalArgs {
    #[arg(long, global = true, env = "SNOWSTOR_CONFIG", value_name = "PATH")]
    pub config: Option<PathBuf>,
    #[arg(
        long = "data-root",
        global = true,
        env = "SNOWSTOR_DATA_ROOT",
        value_name = "PATH"
    )]
    pub data_root: Option<PathBuf>,
    #[arg(
        long = "sqlite-path",
        global = true,
        env = "SNOWSTOR_SQLITE_PATH",
        value_name = "PATH"
    )]
    pub sqlite_path: Option<PathBuf>,
    #[arg(
        long = "sqlite-vec-path",
        global = true,
        env = "SNOWSTOR_SQLITE_VEC_PATH",
        value_name = "PATH"
    )]
    pub sqlite_vec_path: Option<PathBuf>,
    #[arg(
        long = "embedding-dim",
        global = true,
        env = "SNOWSTOR_EMBEDDING_DIM",
        value_name = "DIM"
    )]
    pub embedding_dim: Option<usize>,
    #[arg(
        long = "gc-enabled",
        global = true,
        env = "SNOWSTOR_GC_ENABLED",
        value_name = "BOOL",
        value_parser = parse_bool_arg
    )]
    pub gc_enabled: Option<bool>,
    #[arg(
        long = "orphan-grace-secs",
        global = true,
        env = "SNOWSTOR_ORPHAN_GRACE_SECS",
        value_name = "SECS"
    )]
    pub orphan_grace_secs: Option<u64>,
    #[arg(
        long = "staging-grace-secs",
        global = true,
        env = "SNOWSTOR_STAGING_GRACE_SECS",
        value_name = "SECS"
    )]
    pub staging_grace_secs: Option<u64>,
}

fn parse_bool_arg(value: &str) -> std::result::Result<bool, String> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(format!("invalid boolean value: {value}")),
    }
}

#[derive(Debug, Subcommand)]
pub enum Command {
    Migrate,
    Ingest,
    Watch,
    Export {
        #[arg(long)]
        tree: String,
        #[arg(long = "virtual-path", value_name = "PATH")]
        virtual_path: Option<String>,
        #[arg(long, value_name = "DIR")]
        dest: PathBuf,
    },
    Materialize {
        #[arg(long, value_name = "NAME")]
        tree: Option<String>,
        #[arg(long = "dry-run")]
        dry_run: bool,
    },
    Tree {
        #[command(subcommand)]
        command: TreeCommand,
    },
    Entity {
        #[command(subcommand)]
        command: EntityCommand,
    },
    Gc {
        #[arg(long = "prune-orphans")]
        prune_orphans: bool,
        #[arg(long = "grace-secs", value_name = "SECS")]
        grace_secs: Option<u64>,
        #[arg(long = "orphan-grace-secs", value_name = "SECS")]
        orphan_grace_secs: Option<u64>,
        #[arg(long = "dry-run")]
        dry_run: bool,
    },
    Search {
        query: String,
        #[arg(long)]
        limit: Option<usize>,
    },
    Ai {
        #[command(subcommand)]
        command: AiCommand,
    },
}

#[derive(Debug, Subcommand)]
pub enum TreeCommand {
    Create {
        name: String,
    },
    List,
    Ls {
        name: String,
        virtual_path: Option<String>,
    },
    Mount {
        tree: String,
        virtual_path: String,
        entity_id: Option<String>,
    },
    RmEntry {
        tree: String,
        virtual_path: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum EntityCommand {
    Get {
        id: String,
    },
    Update {
        id: String,
        #[arg(long)]
        mode: Option<String>,
        #[arg(long)]
        mtime: Option<String>,
        #[arg(long)]
        uid: Option<u32>,
        #[arg(long)]
        gid: Option<u32>,
        #[arg(long = "symlink-target")]
        symlink_target: Option<String>,
    },
    Replace {
        id: String,
        source_file: PathBuf,
    },
    Versions {
        id: String,
    },
    Link {
        parent_id: String,
        child_id: String,
        rel_name: Option<String>,
    },
    Unlink {
        parent_id: String,
        child_id: String,
    },
    Relations {
        id: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum AiCommand {
    Pending,
    Set {
        entity_id: String,
        #[arg(long)]
        description: Option<String>,
        #[arg(long)]
        tags: Option<String>,
        #[arg(long = "tag")]
        tag: Vec<String>,
        #[arg(long)]
        status: Option<String>,
        #[arg(long)]
        model: Option<String>,
    },
    Clear {
        entity_id: String,
    },
    SetVec {
        #[arg(long = "entity", value_name = "ENTITY_ID")]
        entity: String,
        #[arg(long = "model", value_name = "MODEL")]
        model: String,
        #[arg(
            long = "vec",
            value_name = "JSON",
            conflicts_with = "file",
            required_unless_present = "file"
        )]
        vec: Option<String>,
        #[arg(
            long = "file",
            value_name = "PATH",
            conflicts_with = "vec",
            required_unless_present = "vec"
        )]
        file: Option<PathBuf>,
    },
    VecSearch {
        #[arg(
            long = "vec",
            value_name = "JSON",
            conflicts_with = "file",
            required_unless_present = "file"
        )]
        vec: Option<String>,
        #[arg(
            long = "file",
            value_name = "PATH",
            conflicts_with = "vec",
            required_unless_present = "vec"
        )]
        file: Option<PathBuf>,
        #[arg(long)]
        limit: Option<usize>,
    },
    RebuildVec {
        #[arg(long = "dim", value_name = "DIM")]
        dim: Option<usize>,
    },
}

pub async fn run(cli: Cli) -> Result<()> {
    let config = load_config(&cli.global)?;
    match cli.command {
        Command::Migrate => run_migrate(&config),
        Command::Ingest => run_ingest(&config),
        Command::Watch => run_watch(&config).await,
        Command::Export {
            tree,
            virtual_path,
            dest,
        } => run_export(&config, &tree, virtual_path.as_deref(), &dest),
        Command::Materialize { tree, dry_run } => {
            run_materialize(&config, tree.as_deref(), dry_run)
        }
        Command::Tree { command } => run_tree(&config, command),
        Command::Entity { command } => commands::run_entity(&config, command),
        Command::Gc {
            prune_orphans,
            grace_secs,
            orphan_grace_secs,
            dry_run,
        } => run_gc(
            &config,
            prune_orphans,
            grace_secs,
            orphan_grace_secs,
            dry_run,
        ),
        Command::Search { query, limit } => run_search(&config, &query, limit),
        Command::Ai { command } => commands::run_ai(&config, command),
    }
}

fn load_config(global: &GlobalArgs) -> Result<AppConfig> {
    let mut config = AppConfig::load_raw(global.config.as_deref())
        .map_err(|err| anyhow!("failed to load configuration: {err}"))?;
    if let Some(value) = &global.data_root {
        config.paths.data_root = value.clone();
    }
    if let Some(value) = &global.sqlite_path {
        config.paths.sqlite_path = value.clone();
    }
    if let Some(value) = global.gc_enabled {
        config.gc.enabled = value;
    }
    if let Some(value) = global.orphan_grace_secs {
        config.gc.orphan_grace_secs = value;
    }
    if let Some(value) = global.staging_grace_secs {
        config.gc.staging_grace_secs = value;
    }
    if let Some(value) = &global.sqlite_vec_path {
        config.ai.sqlite_vec_path = Some(value.clone());
    }
    if let Some(value) = global.embedding_dim {
        config.ai.embedding_dim = Some(value);
    }
    config
        .finalize()
        .map_err(|err| anyhow!("failed to load configuration: {err}"))
}

pub(super) fn open_db(config: &AppConfig) -> Result<MetaDb> {
    let path = &config.paths.sqlite_path;
    let db = MetaDb::open_with_ai_config(
        path,
        config.ai.sqlite_vec_path.as_deref(),
        config.ai.embedding_dim,
    )
    .with_context(|| format!("failed to open SQLite database at {}", path.display()))?;
    if let Some(warning) = db.extension_warning() {
        eprintln!("warning: {warning}");
    }
    Ok(db)
}

fn open_db_dry_run(config: &AppConfig) -> Result<MetaDb> {
    let path = &config.paths.sqlite_path;
    MetaDb::open_read_only(path)
        .with_context(|| format!("failed to open SQLite database at {}", path.display()))
}

pub(super) fn open_store(config: &AppConfig) -> Result<BlobStore> {
    BlobStore::new(&config.paths.data_root).context("failed to open local blob store")
}

fn run_migrate(config: &AppConfig) -> Result<()> {
    let db = open_db(config)?;
    println!("schema_version: {}", db.schema_version()?);
    Ok(())
}

fn print_ingest_report(report: &IngestReport) {
    if report.sources.is_empty() {
        println!("no sources configured");
        return;
    }
    for s in &report.sources {
        println!(
            "source {} (tree {}): files={} symlinks={} directories={} batches={} syncfs={} transactions={} skipped_cooldown={} skipped_unchanged={} skipped_unchanged_entries={} skipped_ignored={}",
            s.source_id, s.tree, s.files_ingested, s.symlinks_ingested, s.directories_ingested,
            s.batches, s.syncfs_calls, s.transactions, s.skipped_cooldown, s.skipped_unchanged,
            s.skipped_unchanged_entries, s.skipped_ignored
        );
    }
}

fn run_ingest(config: &AppConfig) -> Result<()> {
    let db = open_db(config)?;
    let store = open_store(config)?;
    print_ingest_report(&ingest_all(config, &db, &store)?);
    Ok(())
}

async fn run_watch(config: &AppConfig) -> Result<()> {
    let db = open_db(config)?;
    let store = open_store(config)?;
    let interval = Duration::from_secs(config.ingest.poll_interval_secs);
    let stop = Arc::new(AtomicBool::new(false));
    let mut ctrl_c = Box::pin(tokio::signal::ctrl_c());
    loop {
        let mut stopping = stop.load(Ordering::SeqCst);
        let pass_config = config.clone();
        let pass_db = db.clone();
        let pass_store = store.clone();
        let pass_stop = stop.clone();
        let mut handle = tokio::task::spawn_blocking(move || {
            ingest_all_with_stop(
                &pass_config,
                &pass_db,
                &pass_store,
                Some(pass_stop.as_ref()),
            )
        });
        let report = loop {
            tokio::select! {
                biased;
                _ = &mut ctrl_c, if !stopping => {
                    stopping = true;
                    stop.store(true, Ordering::SeqCst);
                }
                result = &mut handle => break result.context("ingest worker panicked")??,
            }
        };
        print_ingest_report(&report);
        if stopping {
            break;
        }
        tokio::select! {
            biased;
            _ = &mut ctrl_c, if !stopping => { break; }
            _ = tokio::time::sleep(interval) => {}
        }
    }
    Ok(())
}

fn run_export(
    config: &AppConfig,
    tree: &str,
    virtual_path: Option<&str>,
    dest: &std::path::Path,
) -> Result<()> {
    let db = open_db(config)?;
    let store = open_store(config)?;
    let report = export_tree(&db, &store, tree, virtual_path, dest)?;
    println!(
        "exported: files={} directories={} symlinks={} empty_directories={}",
        report.files_written,
        report.directories_created,
        report.symlinks_created,
        report.empty_directories_created
    );
    Ok(())
}

fn print_materialize_report(r: &MaterializeReport, dry_run: bool) {
    println!(
        "materialize dry_run={} linked={} unchanged={} unlinked={} dirs_created={} dirs_removed={} symlinks_updated={}",
        dry_run, r.linked, r.unchanged, r.unlinked, r.dirs_created, r.dirs_removed, r.symlinks_updated
    );
}

fn run_materialize(config: &AppConfig, tree: Option<&str>, dry_run: bool) -> Result<()> {
    let db = if dry_run {
        open_db_dry_run(config)?
    } else {
        open_db(config)?
    };
    let store = if dry_run {
        BlobStore::open(&config.paths.data_root)
    } else {
        open_store(config)?
    };
    let report =
        materialize(&db, &store, tree, dry_run).context("incremental materialize failed")?;
    print_materialize_report(&report, dry_run);
    Ok(())
}

fn run_tree(config: &AppConfig, command: TreeCommand) -> Result<()> {
    let db = open_db(config)?;
    match command {
        TreeCommand::Create { name } => {
            let t = db.create_tree(&name)?;
            println!("created tree {} (id={})", t.name, t.id);
        }
        TreeCommand::List => {
            for t in db.list_trees()? {
                println!("{}\t{}\t{}", t.name, t.id, t.created_at.to_rfc3339());
            }
        }
        TreeCommand::Ls { name, virtual_path } => {
            for entry in db.list_resolved_tree_entries(&name, virtual_path.as_deref())? {
                let (id, kind) = match entry.entity.as_ref() {
                    Some(entity) => (entity.id.as_str(), entity.kind.as_str()),
                    None => ("-", "empty-dir"),
                };
                println!("{}\t{}\t{}", entry.virtual_path, id, kind);
            }
        }
        TreeCommand::Mount {
            tree,
            virtual_path,
            entity_id,
        } => {
            let id = match entity_id.as_deref() {
                None | Some("-") | Some("null") | Some("none") | Some("empty") | Some("") => None,
                Some(id) => Some(id),
            };
            let e = db.set_tree_entry(&tree, &virtual_path, id)?;
            println!(
                "mounted {}/{} -> {}",
                tree,
                e.virtual_path,
                e.entity_id.as_deref().unwrap_or("NULL")
            );
        }
        TreeCommand::RmEntry { tree, virtual_path } => {
            if db.remove_tree_entry(&tree, &virtual_path)? {
                println!("removed {tree}/{virtual_path}");
            } else {
                println!("not found: {tree}/{virtual_path}");
            }
        }
    }
    Ok(())
}

fn run_gc(
    config: &AppConfig,
    prune_orphans: bool,
    grace_secs: Option<u64>,
    orphan_grace_secs: Option<u64>,
    dry_run: bool,
) -> Result<()> {
    if !config.gc.enabled {
        println!("gc skipped: disabled by configuration ([gc].enabled = false)");
        return Ok(());
    }
    let db = if dry_run {
        open_db_dry_run(config)?
    } else {
        open_db(config)?
    };
    let store = if dry_run {
        BlobStore::open(&config.paths.data_root)
    } else {
        open_store(config)?
    };
    let now = Utc::now();
    let mr = materialize_all(&db, &store, dry_run)
        .context("pre-GC incremental materialize failed; aborting gc")?;
    print_materialize_report(&mr, dry_run);
    let mut orphan_report = None;
    if prune_orphans {
        let secs = orphan_grace_secs.unwrap_or(config.gc.orphan_grace_secs);
        let grace = ChronoDuration::seconds(i64::try_from(secs).unwrap_or(i64::MAX));
        orphan_report = Some(db.gc_orphan_entities(!dry_run, now, grace)?);
    }
    let options = GcOptions {
        file_grace_secs: grace_secs.unwrap_or(config.gc.orphan_grace_secs),
        staging_grace_secs: config.gc.staging_grace_secs,
        dry_run,
    };
    let report = run_gc_with_db(&db, &store, options).context("filesystem blob GC failed")?;
    println!(
        "gc dry_run={} active_blobs={} deleted={} would_delete={} protected={} skipped={}",
        report.dry_run,
        report.active_blobs,
        report.deleted.len(),
        report.would_delete.len(),
        report.protected.len(),
        report.skipped.len()
    );
    for p in &report.deleted {
        println!("deleted: {p}");
    }
    for p in &report.would_delete {
        println!("would_delete: {p}");
    }
    for p in &report.protected {
        println!("protected: {p}");
    }
    if let Some(o) = orphan_report {
        println!(
            "orphans: total={} eligible={} pruned={}",
            o.total_orphans, o.eligible_orphans, o.pruned_entities
        );
    }
    Ok(())
}

fn run_search(config: &AppConfig, query: &str, limit: Option<usize>) -> Result<()> {
    let db = open_db(config)?;
    let r = db.search_semantics(query, limit)?;
    println!("limit: {}", r.limit);
    for h in r.results {
        println!(
            "{}\t{}\t{}\t{}\t{}",
            h.entity_id,
            h.status.as_str(),
            h.model.as_deref().unwrap_or("-"),
            h.description.as_deref().unwrap_or(""),
            h.tags_json.as_deref().unwrap_or("[]")
        );
    }
    Ok(())
}
