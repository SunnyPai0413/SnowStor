//! 仓库总门禁：负责给数据目录上进程锁，并核对数据盘和 SQLite 的“配对暗号”。
//! - 管什么：所有命令动仓库前都要先过这里，确保同时只有一个写者、且没连错数据库。
//! - 会改哪里：只有在 `snow migrate`（`Init` 模式）时，才会建 `data_root`、写 `<data_root>/.snowstor-store-id`，
//!   并在 SQLite 的 `store_meta` 表里写入同一串暗号。若初始化中断后只有磁盘有暗号，仅允许向空库补写。
//! - 绝不会碰什么：绝不删除任何 Blob、视图文件或源文件；普通命令找不到库或暗号对不上直接停手，
//!   绝不会偷偷新建空库（防止后续 GC 把老文件全当孤儿清光）。

use std::ffi::OsStr;
use std::io::{ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::Path;

use anyhow::{bail, ensure, Context, Result};

use crate::config::AppConfig;
use crate::db::{table_exists, MetaDb};
use crate::fs::{
    create_temp_file_at, flock_fd, fsync_fd, open_dir_nofollow, openat_regular_nofollow, renameat,
    unlinkat, BlobStore,
};
use crate::model::{generate_store_id, validate_store_id};

pub const STORE_ID_FILE: &str = ".snowstor-store-id";

/// 打开仓库的三种姿态：
/// - `Init`：只给 `snow migrate` 用，允许新建目录/数据库并成对生成暗号，也允许沿用磁盘暗号恢复空库。
/// - `Existing`：写命令和 GC 用，拿独占排他锁，要求目录、库和暗号必须全都已就绪。
/// - `ReadOnly`：查询、导出和 `--dry-run` 用，拿共享读锁，只读打开数据库，绝不写盘。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    Init,
    Existing,
    ReadOnly,
}

/// 已经通过身份核验并持锁的仓库会话。
/// `_lock_fd` 只要还活着就一直占着 `data_root` 上的 `flock`，整个 `Store` 被释放时内核会自动解锁。
pub struct Store {
    _lock_fd: OwnedFd,
    pub blobs: BlobStore,
    pub db: MetaDb,
    pub store_id: String,
}

impl Store {
    pub fn open(config: &AppConfig, mode: OpenMode) -> Result<Self> {
        Self::open_paths(
            &config.paths.data_root,
            &config.paths.sqlite_path,
            config.ai.embedding_dim,
            mode,
        )
    }

    /// 打开仓库并完成加锁与身份配对的主流程：
    /// 1. 只有 `Init` 才建 `data_root` 目录；其他模式目录不存在直接报错。
    /// 2. 用不跟软链的方式打开 `data_root` 拿到固定目录句柄，再给它上 `flock`（写排他/读共享）。
    /// 3. 打开底层 `BlobStore` 和 SQLite（锁顺序固定为“先目录锁、后 SQLite”，防并发 GC 与入库互撞）。
    /// 4. 读出硬盘上的 `.snowstor-store-id` 和 SQLite 里的 `store_id` 双向比对；全为空时仅 `Init` 才生成并成对写入。
    ///
    /// 中途报错或断电状态：`Existing`/`ReadOnly` 全程零写入，原样不动；`Init` 若已落盘暗号文件但写 SQLite 失败，
    /// 会尽力撤回暗号文件。若只有磁盘暗号留存，仅 `Init` 可在确认库中没有业务记录后补写 SQLite。
    pub fn open_paths(
        data_root: &Path,
        sqlite_path: &Path,
        embedding_dim: Option<usize>,
        mode: OpenMode,
    ) -> Result<Self> {
        if mode == OpenMode::Init {
            std::fs::create_dir_all(data_root)
                .with_context(|| format!("failed to create data_root {}", data_root.display()))?;
        }
        let lock_fd = open_dir_nofollow(data_root)
            .with_context(|| format!("failed to open data_root {}", data_root.display()))?;
        flock_fd(lock_fd.as_raw_fd(), mode != OpenMode::ReadOnly)
            .with_context(|| format!("failed to lock data_root {}", data_root.display()))?;

        let (blobs, db) = match mode {
            OpenMode::Init => (
                BlobStore::new(data_root)?,
                MetaDb::initialize(sqlite_path, embedding_dim)?,
            ),
            OpenMode::Existing => (
                BlobStore::open_existing(data_root)?,
                MetaDb::open_existing(sqlite_path, embedding_dim)?,
            ),
            OpenMode::ReadOnly => (
                BlobStore::open_existing(data_root)?,
                MetaDb::open_readonly(sqlite_path, embedding_dim)?,
            ),
        };

        let disk_id = read_store_id_file(lock_fd.as_raw_fd())?;
        let db_id = db.get_store_id()?;
        let store_id = resolve_store_id(&lock_fd, &db, disk_id, db_id, mode)?;

        Ok(Self {
            _lock_fd: lock_fd,
            blobs,
            db,
            store_id,
        })
    }
}

/// 沿已锚定的 `data_root` 句柄读取 `.snowstor-store-id`，拒绝软链和非普通文件，防止被掉包去读别处。
fn read_store_id_file(dir_fd: RawFd) -> Result<Option<String>> {
    let name = OsStr::new(STORE_ID_FILE);
    let mut file = match openat_regular_nofollow(dir_fd, name) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err).with_context(|| format!("failed to open {STORE_ID_FILE}")),
    };
    let mut raw = String::new();
    file.read_to_string(&mut raw)
        .with_context(|| format!("failed to read {STORE_ID_FILE}"))?;
    let id = raw.trim();
    validate_store_id(id).with_context(|| format!("invalid {STORE_ID_FILE}"))?;
    Ok(Some(id.to_owned()))
}

/// 原子写入 `.snowstor-store-id`：先写进同目录临时文件并 `sync_all` 刷盘，再改名并刷父目录，确保目录项先于 SQLite 暗号落盘。
fn write_store_id_file(dir_fd: RawFd, store_id: &str) -> Result<()> {
    let (mut file, tmp_name) = create_temp_file_at(dir_fd, "store-id", 0o644)
        .with_context(|| format!("failed to create temp file for {STORE_ID_FILE}"))?;
    let target = OsStr::new(STORE_ID_FILE);
    let outcome = (|| -> Result<()> {
        file.write_all(store_id.as_bytes())?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        renameat(dir_fd, tmp_name.as_os_str(), dir_fd, target)?;
        Ok(())
    })();
    if outcome.is_err() {
        // 写盘或改名已经失败，这里尽力清掉残余临时文件；删失败也没关系，不能覆盖真正的主错误。
        let _ = unlinkat(dir_fd, tmp_name.as_os_str(), false);
    }
    outcome?;
    // 改名已经成功，刷目录失败时保留目标文件，交给下次初始化恢复。
    fsync_fd(dir_fd)?;
    Ok(())
}

/// 只查业务记录，忽略迁移历史和 `store_meta` 里的配置（如向量维度）。查询失败时不允许恢复。
fn business_tables_empty(db: &MetaDb) -> Result<bool> {
    db.with_conn(|conn| {
        let has_rows: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM blobs)
                 OR EXISTS(SELECT 1 FROM entities)
                 OR EXISTS(SELECT 1 FROM entity_versions)
                 OR EXISTS(SELECT 1 FROM entity_relations)
                 OR EXISTS(SELECT 1 FROM trees)
                 OR EXISTS(SELECT 1 FROM tree_entries)
                 OR EXISTS(SELECT 1 FROM recyclebin)
                 OR EXISTS(SELECT 1 FROM business_tombstones)
                 OR EXISTS(SELECT 1 FROM entity_supplements)
                 OR EXISTS(SELECT 1 FROM ingest_clues)
                 OR EXISTS(SELECT 1 FROM mirror_state)
                 OR EXISTS(SELECT 1 FROM ai_semantics)
                 OR EXISTS(SELECT 1 FROM ai_semantics_embeddings)",
            [],
            |row| row.get(0),
        )?;
        if has_rows || !table_exists(conn, "ai_semantics_fts")? {
            return Ok(!has_rows);
        }
        Ok(conn.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM ai_semantics_fts)",
            [],
            |row| row.get(0),
        )?)
    })
}

/// 核对两边的暗号。仅 `Init` 可在两边都缺时新建，或在只有磁盘有暗号且 SQLite 为空库时补写；其他缺失或不一致均拒绝。
fn resolve_store_id(
    lock_fd: &OwnedFd,
    db: &MetaDb,
    disk_id: Option<String>,
    db_id: Option<String>,
    mode: OpenMode,
) -> Result<String> {
    let dir_fd = lock_fd.as_raw_fd();
    match (disk_id, db_id) {
        (Some(disk_id), Some(db_id)) => {
            ensure!(
                disk_id == db_id,
                "store identity mismatch: data_root has {disk_id}, sqlite has {db_id}"
            );
            Ok(disk_id)
        }
        (None, None) => {
            if mode != OpenMode::Init {
                bail!("store not initialized (missing store_id); run 'snow migrate' first");
            }
            let id = generate_store_id();
            validate_store_id(&id)?;
            write_store_id_file(dir_fd, &id)?;
            if let Err(err) = db.set_store_id(&id) {
                // SQLite 没写进去，尽力把刚落盘的暗号文件删回原状；就算删除失败也不影响把真正的数据库错误抛给用户。
                let _ = unlinkat(dir_fd, OsStr::new(STORE_ID_FILE), false);
                return Err(err).context("failed to persist store_id in sqlite; rolled back");
            }
            Ok(id)
        }
        (Some(disk_id), None) if mode == OpenMode::Init && business_tables_empty(db)? => {
            // 上次可能在改名后刷目录失败，补写 SQLite 前先确认目录项已落盘。
            fsync_fd(dir_fd)?;
            db.set_store_id(&disk_id)?;
            Ok(disk_id)
        }
        (Some(_), None) => bail!(
            "store identity mismatch: data_root has {STORE_ID_FILE} but sqlite has no store_id"
        ),
        (None, Some(_)) => bail!(
            "store identity mismatch: sqlite has store_id but data_root is missing {STORE_ID_FILE}"
        ),
    }
}
