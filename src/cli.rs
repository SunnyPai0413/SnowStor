//! `snow` 命令行入口：参数解析、配置优先级合并、按命令加锁派发，以及纯同步的 `snow watch` 监听循环。
//! - 管什么：把用户敲的命令翻译成 `Store::open` + 对应业务调用，并负责用 Linux 自管道处理 Ctrl+C 优雅退出。
//! - 会改哪里：只读查询、导出和 `--dry-run` 走 `OpenMode::ReadOnly` 共享锁绝不改库；写命令走 `OpenMode::Existing` 排他锁；
//!   仅 `snow migrate` 走 `OpenMode::Init` 初始化建库；`entity replace` 会把新文件写进 `blobs/` 并追加版本。
//! - 绝不会碰什么：绝不自己绕开 `Store` 门禁直接动硬盘或 SQLite；`watch` 休眠期间主动释放仓库锁，不阻塞其他只读/管理命令。
use std::fs;
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

use anyhow::{anyhow, bail, Context, Result};
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use clap::{Args, Parser, Subcommand};

use crate::config::AppConfig;
use crate::db::MetaDb;
use crate::export::export_tree;
use crate::fs::{self as sfs, LocalIngestOptions};
use crate::gc::{run_gc_with_db, GcOptions};
use crate::ingest::{ingest_all, ingest_all_with_stop, IngestReport};
use crate::materialize::{materialize, MaterializeReport};
use crate::model::{AiSemanticStatus, EntityKind, EntityMeta, EntityRecord};
use crate::store::{OpenMode, Store};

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
        long = "embedding-dim",
        global = true,
        env = "SNOWSTOR_EMBEDDING_DIM",
        value_name = "DIM"
    )]
    pub embedding_dim: Option<usize>,
    #[arg(long = "gc-enabled", global = true, env = "SNOWSTOR_GC_ENABLED", value_name = "BOOL", value_parser = parse_bool_arg)]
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
    /// Export metadata, plan missing blobs, or apply a peer snapshot locally.
    Sync {
        #[command(subcommand)]
        command: SyncCommand,
    },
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
pub enum SyncCommand {
    /// Write a consistent JSONL snapshot to stdout.
    Export {
        #[arg(long, requires = "after_store_id")]
        after_seq: Option<i64>,
        #[arg(long, requires = "after_seq")]
        after_store_id: Option<String>,
    },
    /// Write relative paths for rsync --files-from.
    Plan {
        #[arg(long)]
        bundle: PathBuf,
        #[arg(long)]
        incoming_dir: Option<PathBuf>,
        #[arg(long)]
        out_missing: PathBuf,
    },
    /// Verify staged blobs and merge a snapshot in one database transaction.
    Apply {
        #[arg(long)]
        bundle: PathBuf,
        #[arg(long)]
        incoming_dir: PathBuf,
        #[arg(long)]
        print_cursor: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum TreeCommand {
    Delete {
        name: String,
    },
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

#[derive(Debug, Clone, Args)]
pub struct VecInput {
    #[arg(
        long = "vec",
        value_name = "JSON",
        conflicts_with = "file",
        required_unless_present = "file"
    )]
    pub vec: Option<String>,
    #[arg(
        long = "file",
        value_name = "PATH",
        conflicts_with = "vec",
        required_unless_present = "vec"
    )]
    pub file: Option<PathBuf>,
}

impl VecInput {
    fn load(&self) -> Result<Vec<f32>> {
        let raw = match (&self.vec, &self.file) {
            (Some(j), None) => j.clone(),
            (None, Some(p)) => fs::read_to_string(p)?,
            (Some(_), Some(_)) => bail!("specify exactly one of --vec or --file"),
            (None, None) => bail!("one of --vec or --file is required"),
        };
        serde_json::from_str(&raw).context("invalid vector JSON")
    }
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
        #[command(flatten)]
        input: VecInput,
    },
    VecSearch {
        #[command(flatten)]
        input: VecInput,
        #[arg(long)]
        limit: Option<usize>,
    },
}

/// 命令行总分发入口：
/// 1. 按 `CLI > 环境变量 > TOML > 默认值` 加载并校验全部配置（含路径重叠和时长上界检查）。
/// 2. 按子命令路由到对应处理函数，由每个分支按读写性质拿对应的仓库锁再干活。
///
/// 中途报错或断电状态：配置校验不过直接退出，硬盘和 SQLite 一点不碰。
pub fn run(cli: Cli) -> Result<()> {
    let config = load_config(&cli.global)?;
    match cli.command {
        Command::Migrate => run_migrate(&config),
        Command::Ingest => run_ingest(&config),
        Command::Watch => run_watch(&config),
        Command::Sync { command } => match command {
            SyncCommand::Export {
                after_seq,
                after_store_id,
            } => crate::sync::export_sync(
                &config,
                after_seq,
                after_store_id.as_deref(),
                std::io::stdout().lock(),
            ),
            SyncCommand::Plan {
                bundle,
                incoming_dir,
                out_missing,
            } => crate::sync::plan_sync(&config, &bundle, incoming_dir.as_deref(), &out_missing),
            SyncCommand::Apply {
                bundle,
                incoming_dir,
                print_cursor,
            } => {
                let (source, seq) = crate::sync::apply_sync(&config, &bundle, &incoming_dir)?;
                if print_cursor {
                    println!("{source} {seq}");
                }
                Ok(())
            }
        },
        Command::Export {
            tree,
            virtual_path,
            dest,
        } => run_export(&config, &tree, virtual_path.as_deref(), &dest),
        Command::Materialize { tree, dry_run } => {
            run_materialize(&config, tree.as_deref(), dry_run)
        }
        Command::Tree { command } => run_tree(&config, command),
        Command::Entity { command } => run_entity(&config, command),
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
        Command::Ai { command } => run_ai(&config, command),
    }
}

fn apply<T: Clone>(dst: &mut T, src: &Option<T>) {
    if let Some(v) = src {
        *dst = v.clone();
    }
}

fn load_config(global: &GlobalArgs) -> Result<AppConfig> {
    let mut config = AppConfig::load_raw(global.config.as_deref())
        .map_err(|err| anyhow!("failed to load configuration: {err}"))?;
    apply(&mut config.paths.data_root, &global.data_root);
    apply(&mut config.paths.sqlite_path, &global.sqlite_path);
    apply(&mut config.gc.enabled, &global.gc_enabled);
    apply(&mut config.gc.orphan_grace_secs, &global.orphan_grace_secs);
    apply(
        &mut config.gc.staging_grace_secs,
        &global.staging_grace_secs,
    );
    config.ai.embedding_dim = global.embedding_dim.or(config.ai.embedding_dim);
    config
        .finalize()
        .map_err(|err| anyhow!("failed to load configuration: {err}"))
}

/// 除 `migrate` 外所有命令的统一开库门禁：`read_only = true` 拿共享读锁且只读开库，`false` 拿排他写锁。
fn open_store(config: &AppConfig, read_only: bool) -> Result<Store> {
    Store::open(
        config,
        [OpenMode::Existing, OpenMode::ReadOnly][usize::from(read_only)],
    )
}

fn run_migrate(config: &AppConfig) -> Result<()> {
    let store = Store::open(config, OpenMode::Init)?;
    println!("schema_version: {}", store.db.schema_version()?);
    Ok(())
}

fn print_ingest_report(report: &IngestReport) {
    if report.sources.is_empty() {
        println!("no sources configured");
        return;
    }
    for s in &report.sources {
        println!(
            "source {} (tree {}): files={} symlinks={} directories={} deduped={} skipped={} batches={} sources_deleted={} delete_warnings={} materialized={}",
            s.source_id, s.tree, s.files_ingested, s.symlinks_ingested, s.empty_dirs_ingested,
            s.files_deduped, s.files_skipped, s.batches_committed, s.sources_deleted,
            s.delete_warnings, s.materialized
        );
    }
}

fn run_ingest(config: &AppConfig) -> Result<()> {
    let store = open_store(config, false)?;
    let report = ingest_all(&store.db, &store.blobs, config)?;
    print_ingest_report(&report);
    Ok(())
}

// `watch` 专用的全局信号通信槽：Linux 信号处理函数里不能加锁也不能分配内存，只能原子写标志并往自管道塞 1 字节。
static STOP: AtomicBool = AtomicBool::new(false);
static SIGNAL_FD: AtomicI32 = AtomicI32::new(-1);

/// 收到 `SIGINT`（Ctrl+C）或 `SIGTERM` 时由内核异步回调：只置停机标志并往管道写 1 字节叫醒正在休眠的 `poll`。
extern "C" fn on_signal(_sig: libc::c_int) {
    STOP.store(true, Ordering::SeqCst);
    let fd = SIGNAL_FD.load(Ordering::SeqCst);
    if fd >= 0 {
        let byte = 1u8;
        // 调用 async-signal-safe 的 Linux `write` 往非阻塞自管道塞 1 字节；管道已满写失败也无妨，说明已有唤醒字节在里面。
        unsafe {
            libc::write(fd, (&byte as *const u8).cast::<libc::c_void>(), 1);
        }
    }
}

/// 纯同步 `watch` 的信号自管道守卫：把读写两端交给 `OwnedFd` 托管，退出时通过 `Drop` 自动恢复系统默认信号处理并关掉 fd。
struct SignalPipe {
    read: OwnedFd,
    _write: OwnedFd,
}

impl SignalPipe {
    fn install() -> Result<Self> {
        let mut fds = [0; 2];
        // 调用 Linux `pipe2` 建自唤醒管道：`O_NONBLOCK` 防止连按 Ctrl+C 写满管道卡死信号回调，`O_CLOEXEC` 防句柄漏给子进程。
        if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        // 立刻把内核刚创建的读写两个裸 fd 交给 `OwnedFd` 托管，确保任何路径退出都不会泄露句柄。
        let (read, write) = unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) };
        STOP.store(false, Ordering::SeqCst);
        SIGNAL_FD.store(write.as_raw_fd(), Ordering::SeqCst);
        let handler: extern "C" fn(libc::c_int) = on_signal;
        // 零初始化 C 结构体 `sigaction`，准备接管 SIGINT 和 SIGTERM。
        let mut sa: libc::sigaction = unsafe { std::mem::zeroed() };
        sa.sa_sigaction = handler as usize;
        // 清空信号掩码，不额外屏蔽其他信号。
        unsafe { libc::sigemptyset(&mut sa.sa_mask) };
        for sig in [libc::SIGINT, libc::SIGTERM] {
            // 调用 Linux `sigaction` 注册自定义停机回调，避免按 Ctrl+C 直接强杀导致当前批次写到一半中断。
            if unsafe { libc::sigaction(sig, &sa, std::ptr::null_mut()) } != 0 {
                SIGNAL_FD.store(-1, Ordering::SeqCst);
                return Err(std::io::Error::last_os_error().into());
            }
        }
        Ok(Self {
            read,
            _write: write,
        })
    }

    fn wait(&self, timeout_ms: i32) -> Result<()> {
        let mut pfd = libc::pollfd {
            fd: self.read.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        loop {
            // 调用 Linux `poll` 零 CPU 占用地等 `timeout_ms` 毫秒，或等管道收到信号字节瞬间唤醒。
            let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
            if rc > 0 {
                let mut buf = [0u8; 32];
                // 把自管道里攒着的唤醒字节排空，保持管道状态干净（忽略读返回值）。
                unsafe {
                    libc::read(self.read.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len());
                }
                return Ok(());
            }
            if rc == 0 {
                return Ok(());
            }
            let err = std::io::Error::last_os_error();
            if err.kind() != ErrorKind::Interrupted {
                return Err(err.into());
            }
            if STOP.load(Ordering::SeqCst) {
                return Ok(());
            }
        }
    }
}

/// `watch` 无论正常退出还是报错返回，`Drop` 都会自动把 `SIGINT`/`SIGTERM` 还原成系统默认行为、把全局写端 fd 置回 `-1`，
/// 随后两个 `OwnedFd` 也会自动关闭管道句柄，绝不留下野信号回调。
impl Drop for SignalPipe {
    fn drop(&mut self) {
        for sig in [libc::SIGINT, libc::SIGTERM] {
            // 调用 Linux `signal(..., SIG_DFL)` 恢复默认信号处理，防止句柄关闭后信号回调还在往失效 fd 写数据。
            unsafe { libc::signal(sig, libc::SIG_DFL) };
        }
        SIGNAL_FD.store(-1, Ordering::SeqCst);
    }
}

/// 纯同步轮询入库主循环（不依赖 `tokio`）：
/// 1. 先安装 `SignalPipe` 接管 Ctrl+C / SIGTERM。
/// 2. 每轮以写模式打开 `Store`（拿排他锁）→ 执行 `ingest_all_with_stop` → 打印本轮报告。
/// 3. 单轮打开或入库失败时告警，休眠前释放仓库锁，这样休眠期间其他 `snow` 命令（查询/导出/GC）不会被卡住。
/// 4. 用 `pipe.wait` 睡满轮询间隔，中途收到 Ctrl+C 立刻醒来跳出循环并由 `Drop` 恢复默认信号。
///
/// 中途报错或断电状态：收到 Ctrl+C 时会先把当前已开始的批次完整刷盘并提交再退出，绝不留半截批次。
fn run_watch(config: &AppConfig) -> Result<()> {
    let pipe = SignalPipe::install().context("failed to install signal handlers")?;
    let timeout_ms =
        i32::try_from(config.ingest.poll_interval_secs.saturating_mul(1000)).unwrap_or(i32::MAX);
    while !STOP.load(Ordering::SeqCst) {
        match open_store(config, false)
            .and_then(|store| ingest_all_with_stop(&store.db, &store.blobs, config, &STOP))
        {
            Ok(report) => print_ingest_report(&report),
            Err(err) => crate::warn_log(&format!("watch round failed: {err:#}")),
        }
        if STOP.load(Ordering::SeqCst) {
            break;
        }
        pipe.wait(timeout_ms)?;
    }
    Ok(())
}

fn run_export(
    config: &AppConfig,
    tree: &str,
    virtual_path: Option<&str>,
    dest: &Path,
) -> Result<()> {
    let store = open_store(config, true)?;
    let report = export_tree(&store.db, &store.blobs, tree, virtual_path, dest)?;
    println!(
        "exported: files={} directories={} symlinks={} reflinked={} copied={}",
        report.files_exported,
        report.dirs_created,
        report.symlinks_exported,
        report.reflinked,
        report.copied
    );
    Ok(())
}

fn print_materialize_report(r: &MaterializeReport, dry_run: bool) {
    println!("materialize dry_run={} linked={} unchanged={} unlinked={} dirs_created={} dirs_removed={} symlinks_updated={}",
        dry_run, r.linked, r.unchanged, r.unlinked, r.dirs_created, r.dirs_removed, r.symlinks_updated);
}

fn run_materialize(config: &AppConfig, tree: Option<&str>, dry_run: bool) -> Result<()> {
    let store = open_store(config, dry_run)?;
    let report = materialize(&store.db, &store.blobs, tree, dry_run)
        .context("incremental materialize failed")?;
    print_materialize_report(&report, dry_run);
    Ok(())
}

fn run_tree(config: &AppConfig, command: TreeCommand) -> Result<()> {
    let store = open_store(
        config,
        matches!(&command, TreeCommand::List | TreeCommand::Ls { .. }),
    )?;
    let db = &store.db;
    match command {
        TreeCommand::Delete { name } => {
            db.delete_tree(&name)?;
            crate::materialize::project(db, &store.blobs, Some([name].into()), false)?;
        }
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
            for entry in db.list_tree_entries(&name, virtual_path.as_deref())? {
                let (id, kind) = entry
                    .entity
                    .as_ref()
                    .map_or(("-", "empty-dir"), |e| (e.id.as_str(), e.kind.as_str()));
                println!("{}\t{}\t{}", entry.virtual_path, id, kind);
            }
        }
        TreeCommand::Mount {
            tree,
            virtual_path,
            entity_id,
        } => {
            let id = entity_id
                .as_deref()
                .filter(|v| !matches!(*v, "-" | "null" | "none" | "empty" | ""));
            let e = db.mount_tree_entry(&tree, &virtual_path, id)?;
            println!(
                "mounted {}/{} -> {}",
                tree,
                e.virtual_path,
                e.entity_id.as_deref().unwrap_or("NULL")
            );
        }
        TreeCommand::RmEntry { tree, virtual_path } => {
            let verb = if db.remove_tree_entry(&tree, &virtual_path)? {
                "removed"
            } else {
                "not found:"
            };
            println!("{verb} {tree}/{virtual_path}");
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

fn file_meta_from_stat(st: &libc::stat) -> EntityMeta {
    let mtime =
        DateTime::<Utc>::from_timestamp(st.st_mtime, st.st_mtime_nsec.clamp(0, 999_999_999) as u32)
            .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
            .to_rfc3339_opts(SecondsFormat::Nanos, true);
    EntityMeta {
        mtime,
        mode: st.st_mode & 0o7777,
        uid: Some(st.st_uid),
        gid: Some(st.st_gid),
        symlink_target: None,
    }
}

fn require_entity(db: &MetaDb, id: &str) -> Result<EntityRecord> {
    db.get_entity(id)?
        .ok_or_else(|| anyhow!("entity not found: {id}"))
}

fn run_entity(config: &AppConfig, command: EntityCommand) -> Result<()> {
    let read_only = matches!(
        &command,
        EntityCommand::Get { .. }
            | EntityCommand::Versions { .. }
            | EntityCommand::Relations { .. }
    );
    let store = open_store(config, read_only)?;
    let db = &store.db;
    match command {
        EntityCommand::Get { id } => {
            let e = require_entity(db, &id)?;
            let versions = db
                .list_entity_versions(&id)?
                .iter()
                .map(|v| v.version.to_string())
                .collect::<Vec<_>>()
                .join(",");
            let blob = e.blob_hash.as_ref().map(|h| h.as_str()).unwrap_or("-");
            println!("id: {}\nkind: {}\nblob_hash: {blob}\nmeta_json: {}\nversions: {versions}\ncreated_at: {}\nupdated_at: {}",
                e.id, e.kind, e.meta_json, e.created_at.to_rfc3339(), e.updated_at.to_rfc3339());
        }
        EntityCommand::Update {
            id,
            mode,
            mtime,
            uid,
            gid,
            symlink_target,
        } => {
            let parsed_mode = mode.as_deref().map(parse_octal_mode).transpose()?;
            let updated = db.patch_entity_meta(
                &id,
                mtime,
                parsed_mode,
                uid.map(Some),
                gid.map(Some),
                symlink_target,
            )?;
            println!(
                "updated entity {}: meta_json={}",
                updated.id, updated.meta_json
            );
        }
        EntityCommand::Replace { id, source_file } => {
            // 替换文件实体内容的 4 步顺序：
            // 1. 先核对实体存在且是文件类型，再单次 `O_NOFOLLOW` 打开源文件并固定 fd（防读取中途路径被调包）。
            // 2. 在同一个 fd 上取 `fstat` 元数据并算 SHA-256。
            // 3. 把新内容原子写进 `blobs/` 并执行一次 `syncfs` 落盘。
            // 4. 单事务更新 SQLite 指向新 Blob 并单调追加历史版本（旧版本 Blob 仍保留在库和盘上）。
            // 中途报错或断电状态：第 4 步前失败数据库原样未动；源文件全程只读绝不修改。
            let e = require_entity(db, &id)?;
            if e.kind != EntityKind::File {
                bail!("entity {id} is not a file entity");
            }
            let mut file = sfs::open_regular_nofollow(&source_file)
                .with_context(|| format!("failed to open source file {}", source_file.display()))?;
            let st = sfs::fstat(file.as_raw_fd())?;
            let (hash, size) = sfs::hash_file_sha256(&mut file)?;
            let meta = file_meta_from_stat(&st);
            meta.validate(EntityKind::File)?;
            store
                .blobs
                .ingest_open_file(&file, &hash, LocalIngestOptions::default())?;
            store.blobs.syncfs()?;
            let (record, version) =
                db.replace_entity_blob(&id, &hash, size, Some(&meta.to_json()?))?;
            println!(
                "replaced entity {} with {} (version {}, size {})",
                record.id, hash, version, size
            );
        }
        EntityCommand::Versions { id } => {
            require_entity(db, &id)?;
            for v in db.list_entity_versions(&id)? {
                println!(
                    "{}\t{}\t{}",
                    v.version,
                    v.blob_hash,
                    v.created_at.to_rfc3339()
                );
            }
        }
        EntityCommand::Link {
            parent_id,
            child_id,
            rel_name,
        } => {
            let rel = rel_name.unwrap_or_else(|| "link".to_string());
            let r = db.add_relation(&parent_id, &child_id, &rel)?;
            println!("linked {} -> {} [{}]", r.parent_id, r.child_id, r.rel_name);
        }
        EntityCommand::Unlink {
            parent_id,
            child_id,
        } => {
            let verb = if db.remove_relation(&parent_id, &child_id)? {
                "unlinked"
            } else {
                "relation not found:"
            };
            println!("{verb} {parent_id} -> {child_id}");
        }
        EntityCommand::Relations { id } => {
            require_entity(db, &id)?;
            for r in db.list_relations(&id)? {
                println!("{}\t{}\t{}", r.parent_id, r.child_id, r.rel_name);
            }
        }
    }
    Ok(())
}

fn duration_secs(secs: u64, label: &str) -> Result<Duration> {
    let secs = i64::try_from(secs).map_err(|_| anyhow!("{label} out of range: {secs}"))?;
    Duration::try_seconds(secs).ok_or_else(|| anyhow!("{label} out of range: {secs}"))
}

/// `snow gc` 命令入口：
/// 1. 若配置关闭 GC，直接打印跳过不碰仓库。
/// 2. 合并 CLI 与配置里的宽限期秒数并做安全范围转换（防止超大秒数导致 chrono 崩溃）。
/// 3. 按是否 `dry_run` 选择只读共享锁或独占写锁打开 `Store`，再交给 `run_gc_with_db` 执行“先投影、后规划/删除”。
///
/// 中途报错或断电状态：`dry_run` 全程零写入；真跑若在投影阶段报错会立刻停手，不删任何 Blob。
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
    let blob_secs = grace_secs.unwrap_or(config.gc.orphan_grace_secs);
    let orphan_secs = if prune_orphans {
        orphan_grace_secs.unwrap_or(blob_secs)
    } else {
        blob_secs
    };
    let staging_secs = grace_secs.unwrap_or(config.gc.staging_grace_secs);
    let opts = GcOptions {
        enabled: true,
        prune_orphans,
        dry_run,
        orphan_grace: duration_secs(orphan_secs, "gc orphan grace")?,
        staging_grace: duration_secs(staging_secs, "gc staging grace")?,
    };
    let store = open_store(config, dry_run)?;
    let report =
        run_gc_with_db(&store.db, &store.blobs, &opts).context("filesystem blob GC failed")?;
    println!(
        "gc dry_run={} skipped={} blobs_scanned={} orphan_blobs={} blobs_deleted={} staging_deleted={} db_blobs_removed={} bytes_reclaimed={}",
        report.dry_run, report.skipped, report.blobs_scanned, report.orphan_blobs_found,
        report.blobs_deleted, report.staging_deleted, report.db_blobs_removed, report.bytes_reclaimed
    );
    if prune_orphans {
        println!(
            "orphans: total={} eligible={} pruned={}",
            report.orphan_entities_total,
            report.orphan_entities_eligible,
            report.orphan_entities_pruned
        );
    }
    Ok(())
}

fn run_search(config: &AppConfig, query: &str, limit: Option<usize>) -> Result<()> {
    let store = open_store(config, true)?;
    let r = store.db.search_semantics(query, limit)?;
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

fn parse_tags(tags: Option<&str>, extra: &[String]) -> Result<Option<String>> {
    if tags.is_none() && extra.is_empty() {
        return Ok(None);
    }
    let mut list: Vec<String> = Vec::new();
    if let Some(raw) = tags {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            if trimmed.starts_with('[') {
                list.extend(
                    serde_json::from_str::<Vec<String>>(trimmed).context("invalid tags JSON")?,
                );
            } else {
                list.extend(
                    trimmed
                        .split(',')
                        .map(str::trim)
                        .filter(|v| !v.is_empty())
                        .map(String::from),
                );
            }
        }
    }
    list.extend(
        extra
            .iter()
            .map(|t| t.trim())
            .filter(|t| !t.is_empty())
            .map(String::from),
    );
    Ok(Some(serde_json::to_string(&list)?))
}

fn run_ai(config: &AppConfig, command: AiCommand) -> Result<()> {
    let store = open_store(
        config,
        matches!(&command, AiCommand::Pending | AiCommand::VecSearch { .. }),
    )?;
    let db = &store.db;
    match command {
        AiCommand::Pending => {
            for e in db.list_ai_pending(None)? {
                let (status, model, desc, tags) = db
                    .get_ai_semantics(&e.id)?
                    .map_or((AiSemanticStatus::Pending, None, None, None), |r| {
                        (r.status, r.model, r.description, r.tags_json)
                    });
                println!(
                    "{}\t{}\t{}\t{}\t{}",
                    e.id,
                    status.as_str(),
                    model.as_deref().unwrap_or("-"),
                    desc.as_deref().unwrap_or(""),
                    tags.as_deref().unwrap_or("[]")
                );
            }
        }
        AiCommand::Set {
            entity_id,
            description,
            tags,
            tag,
            status,
            model,
        } => {
            let parsed_tags = parse_tags(tags.as_deref(), &tag)?;
            let parsed_status = status
                .as_deref()
                .map(str::parse::<AiSemanticStatus>)
                .transpose()?;
            let record =
                db.patch_ai_semantics(&entity_id, description, parsed_tags, parsed_status, model)?;
            println!(
                "set ai semantic for {}: status={} tags_json={}",
                record.entity_id,
                record.status.as_str(),
                record.tags_json.as_deref().unwrap_or("[]")
            );
        }
        AiCommand::Clear { entity_id } => {
            println!(
                "cleared ai semantic for {entity_id}: {}",
                db.clear_ai_semantics(&entity_id)?
            );
        }
        AiCommand::SetVec {
            entity,
            model,
            input,
        } => {
            let r = db.set_ai_embedding(&entity, &model, &input.load()?)?;
            println!("set-vec {}: model={} dim={}", r.entity_id, r.model, r.dim);
        }
        AiCommand::VecSearch { input, limit } => {
            let r = db.vec_search(&input.load()?, limit)?;
            println!("limit: {}", r.limit);
            println!("backend: exact-cosine");
            for h in r.results {
                println!(
                    "{}\t{:.6}\t{}\t{}",
                    h.entity_id,
                    h.score,
                    h.description.as_deref().unwrap_or(""),
                    h.tags_json.as_deref().unwrap_or("[]")
                );
            }
        }
    }
    Ok(())
}
