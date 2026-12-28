//! 仓库垃圾回收（GC）：清理长期没人引用的孤儿实体、孤儿 Blob 和过期暂存文件。
//! - 管什么：先只读规划（`plan_gc`），执行时再复核引用并清理缺失文件的残留记录。
//! - 会改哪里：先触发全树投影刷新 `views/`，再删 SQLite 里的孤儿实体记录、删 `<data_root>/blobs/` 的过期孤儿文件、
//!   同步删 SQLite 里的 `blobs` 与 `mirror_state` 记录，最后清掉 `<data_root>/staging/` 里的超期临时文件。
//! - 绝不会碰什么：绝不删任何仍被当前实体或历史版本引用的 Blob；绝不修改用户源目录；
//!   绝不跟随任何软链去删仓库外的文件；一旦投影失败立刻中止，什么都不删。
use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};

use anyhow::Result;
use chrono::{DateTime, Duration, Utc};

use crate::config::{DEFAULT_ORPHAN_GRACE_SECS, DEFAULT_STAGING_GRACE_SECS};
use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore};
use crate::materialize::{materialize_all, MaterializeReport};
use crate::model::BlobHash;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcOptions {
    pub enabled: bool,
    pub prune_orphans: bool,
    pub orphan_grace: Duration,
    pub staging_grace: Duration,
    pub dry_run: bool,
}
impl Default for GcOptions {
    fn default() -> Self {
        let secs = |n: u64| Duration::seconds(n as i64);
        Self {
            enabled: true,
            prune_orphans: false,
            dry_run: false,
            orphan_grace: secs(DEFAULT_ORPHAN_GRACE_SECS),
            staging_grace: secs(DEFAULT_STAGING_GRACE_SECS),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcPlan {
    pub enabled: bool,
    pub orphan_total: usize,
    pub eligible_orphan_entities: Vec<String>,
    pub orphan_blobs: Vec<BlobHash>,
    pub orphan_blob_bytes: u64,
    pub stale_staging: Vec<(OsString, u64)>,
    pub materialize_report: MaterializeReport,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcReport {
    pub skipped: bool,
    pub dry_run: bool,
    pub orphan_entities_total: usize,
    pub orphan_entities_eligible: usize,
    pub orphan_entities_pruned: usize,
    pub blobs_scanned: usize,
    pub orphan_blobs_found: usize,
    pub blobs_deleted: usize,
    pub bytes_reclaimed: u64,
    pub staging_deleted: usize,
    pub db_blobs_removed: usize,
}

/// 带数据库协同的 GC 总入口：
/// 1. 调 `plan_gc` 先预检投影并算出完整删除清单（包含模拟摘除孤儿实体后的精确待删 Blob）。
/// 2. 若是 `dry_run` 直接交出统计，硬盘与数据库零写入。
/// 3. 否则把同一份清单交给 `apply_gc` 执行物理删除和数据库对账。
///
/// 中途报错或断电状态：投影或规划阶段失败零删除；真删阶段中断时已删盘的 Blob 会尽力同步对账，重跑 GC 即可幂等收尾。
pub fn run_gc_with_db(db: &MetaDb, store: &BlobStore, opts: &GcOptions) -> Result<GcReport> {
    let (plan, planned) = plan_gc(db, store, opts)?;
    if opts.dry_run {
        return Ok(planned);
    }
    let mut report = apply_gc(db, store, &plan)?;
    report.blobs_scanned = planned.blobs_scanned;
    Ok(report)
}

/// 生成完整的 GC 行动计划（只读扫描，不删任何 Blob 或实体）：
/// 1. 若配置 `[gc].enabled = false`，直接返回跳过。
/// 2. 只读预检全树投影 `materialize_all`；投影一出错立刻中止 GC。
/// 3. 冻结同一基准时间 `now`：若开了 `--prune-orphans`，先筛出超过宽限期的孤儿实体，
///    再把它们（含历史版本）的引用从活跃集合里扣除，估算摘除后的待删量。
/// 4. 只读扫一遍 `blobs/` 和 `staging/`，挑出不在活跃集合且 mtime 超宽限期的文件打成清单。
///
/// 中途报错或断电状态：本函数不写盘、不写库。
pub fn plan_gc(db: &MetaDb, store: &BlobStore, opts: &GcOptions) -> Result<(GcPlan, GcReport)> {
    if !opts.enabled {
        return Ok((
            GcPlan {
                enabled: false,
                ..GcPlan::default()
            },
            skipped(opts.dry_run),
        ));
    }
    let materialize_report = materialize_all(db, store, true)?;
    let now = Utc::now();
    let (orphan_total, eligible, active) = if opts.prune_orphans {
        let (total, eligible) = db.list_eligible_orphan_entities(opts.orphan_grace, now)?;
        let active = db.active_blob_hashes_excluding_entities(&eligible)?;
        (total, eligible, active)
    } else {
        (0, Vec::new(), db.active_blob_hashes()?)
    };
    let base = GcPlan {
        enabled: true,
        orphan_total,
        eligible_orphan_entities: eligible,
        materialize_report,
        ..GcPlan::default()
    };
    scan_into(store, &active, opts, now, base)
}

pub fn apply_gc(db: &MetaDb, store: &BlobStore, plan: &GcPlan) -> Result<GcReport> {
    // 真删前先刷新所有视图，投影失败就中止，禁用 GC 时也不写盘。
    if plan.enabled {
        materialize_all(db, store, false)?;
    }
    apply_plan(Some(db), store, plan)
}

/// 只清理底层 `blobs/` 和 `staging/` 的入口（不连 SQLite，主要给底层调用方和单测用）。
pub fn run_blob_gc(
    store: &BlobStore,
    active_hashes: &HashSet<BlobHash>,
    orphan_grace: Duration,
    staging_grace: Duration,
    dry_run: bool,
) -> Result<GcReport> {
    let opts = GcOptions {
        enabled: true,
        prune_orphans: false,
        orphan_grace,
        staging_grace,
        dry_run,
    };
    let base = GcPlan {
        enabled: true,
        ..GcPlan::default()
    };
    let (plan, report) = scan_into(store, active_hashes, &opts, Utc::now(), base)?;
    if dry_run {
        return Ok(report);
    }
    let mut applied = apply_plan(None, store, &plan)?;
    applied.blobs_scanned = report.blobs_scanned;
    Ok(applied)
}

fn skipped(dry_run: bool) -> GcReport {
    GcReport {
        skipped: true,
        dry_run,
        ..GcReport::default()
    }
}

fn scan_into(
    store: &BlobStore,
    active: &HashSet<BlobHash>,
    opts: &GcOptions,
    now: DateTime<Utc>,
    mut plan: GcPlan,
) -> Result<(GcPlan, GcReport)> {
    let (orphans, bytes, scanned) = scan_blobs(store, active, now, opts.orphan_grace)?;
    plan.orphan_blobs = orphans;
    plan.orphan_blob_bytes = bytes;
    plan.stale_staging = scan_staging(store, now, opts.staging_grace)?;
    let mut report = report_from_plan(&plan, opts.dry_run);
    report.blobs_scanned = scanned;
    Ok((plan, report))
}

fn report_from_plan(plan: &GcPlan, dry_run: bool) -> GcReport {
    let staging_bytes: u64 = plan.stale_staging.iter().map(|(_, s)| *s).sum();
    let found = plan.orphan_blobs.len();
    GcReport {
        dry_run,
        orphan_entities_total: plan.orphan_total,
        orphan_entities_eligible: plan.eligible_orphan_entities.len(),
        blobs_scanned: found,
        orphan_blobs_found: found,
        bytes_reclaimed: plan.orphan_blob_bytes + staging_bytes,
        ..GcReport::default()
    }
}

/// 按 `GcPlan` 真正执行删除与对账的主流程：
/// 1. 若有待删孤儿实体，先从 SQLite 删除它们（数据库外键会级联清掉对应的历史版本和 AI 记录）。
/// 2. 复核当前和历史引用，通过固定目录句柄逐个删除仍无引用的孤儿 Blob（中途出错会先对已删部分和 SQLite 对账再抛错）。
/// 3. 把已确认删盘的 Blob 和此前已失去文件的无引用记录从 SQLite `blobs` 表清掉（级联删掉 `mirror_state`，防止 Mirror 误以为文件还在而跳过重入库）。
/// 4. 删除 `staging/` 里超期的残余临时文件。
///
/// 中途报错或断电状态：第 2 步若半路报 I/O 错，会立刻先把已删盘的 Blob 在库里销账；
/// 若突然断电导致硬盘删了而库里还留着，下次重跑 `snow gc` 时遇到文件已消失（NotFound）同样会计入对账，最终一致。
fn apply_plan(db: Option<&MetaDb>, store: &BlobStore, plan: &GcPlan) -> Result<GcReport> {
    if !plan.enabled {
        return Ok(skipped(false));
    }
    let pruned = match db.filter(|_| !plan.eligible_orphan_entities.is_empty()) {
        Some(db) => db.delete_entities_by_ids(&plan.eligible_orphan_entities)?,
        None => 0,
    };
    // 规划后可能有新实体或历史版本引用了待删 Blob，摘除孤儿实体后再查一次。
    let live_active = db
        .map(MetaDb::active_blob_hashes)
        .transpose()?
        .unwrap_or_default();
    let candidates = plan
        .orphan_blobs
        .iter()
        .filter(|hash| !live_active.contains(*hash));
    let (confirmed, blob_bytes) = delete_blob_files(store, candidates, db)?;
    let blobs_deleted = confirmed.len();
    let db_blobs_removed = if let Some(db) = db {
        let mut missing: HashSet<_> = confirmed.into_iter().collect();
        for hash in db.list_unreferenced_blobs()? {
            // 不跟随软链；只有明确不存在才补销账，非普通文件和其他 I/O 错误都保留现场。
            if !missing.contains(&hash)
                && !live_active.contains(&hash)
                && matches!(store.stat_blob(&hash), Err(e) if e.kind() == ErrorKind::NotFound)
            {
                missing.insert(hash);
            }
        }
        db.delete_unreferenced_blobs(&missing.into_iter().collect::<Vec<_>>())?
    } else {
        0
    };
    let (staging_deleted, staging_bytes) = delete_stale_staging(store, &plan.stale_staging)?;
    Ok(GcReport {
        orphan_entities_pruned: pruned,
        blobs_deleted,
        bytes_reclaimed: blob_bytes + staging_bytes,
        staging_deleted,
        db_blobs_removed,
        ..report_from_plan(plan, false)
    })
}

/// 逐个删除孤儿 Blob；只有“文件本来就没了（NotFound）”算正常跳过，任何其他 I/O 错误都会先触发数据库对账再中止。
fn delete_blob_files<'a>(
    store: &BlobStore,
    hashes: impl Iterator<Item = &'a BlobHash>,
    db: Option<&MetaDb>,
) -> Result<(Vec<BlobHash>, u64)> {
    let (mut confirmed, mut reclaimed) = (Vec::new(), 0u64);
    for hash in hashes {
        match delete_one_blob(store.blobs_fd(), hash) {
            Ok(Some(size)) => {
                confirmed.push(hash.clone());
                reclaimed += size;
            }
            Ok(None) => {}
            Err(err) => return Err(abort_delete(db, &confirmed, hash, err)),
        }
    }
    Ok((confirmed, reclaimed))
}

fn delete_one_blob(blobs_fd: RawFd, hash: &BlobHash) -> Result<Option<u64>> {
    let (p1, p2, name) = hash.shard_parts();
    let opened = sfs::openat_dir_nofollow(blobs_fd, OsStr::new(p1)).and_then(|d1| {
        let d2 = sfs::openat_dir_nofollow(d1.as_raw_fd(), OsStr::new(p2))?;
        Ok((d1, d2))
    });
    let (shard1, shard2) = match opened {
        Ok(pair) => pair,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Some(0)),
        Err(e) => return Err(e.into()),
    };
    let leaf = OsStr::new(name);
    let Some(st) = stat_opt(shard2.as_raw_fd(), leaf)? else {
        return Ok(Some(0));
    };
    if !sfs::mode_is_file(&st) {
        crate::warn_log(&format!("gc: skipping non-regular blob {hash}"));
        return Ok(None);
    }
    match sfs::unlinkat(shard2.as_raw_fd(), leaf, false) {
        Ok(()) => {
            // 删完 Blob 后顺手尝试清掉可能变空的二级/一级分片目录；目录非空（还有别的 Blob）或已被删都会报错，
            // 留着空分片目录对仓库完全无害，所以这里故意忽略失败。
            let _ = (
                sfs::unlinkat(shard1.as_raw_fd(), OsStr::new(p2), true),
                sfs::unlinkat(blobs_fd, OsStr::new(p1), true),
            );
            Ok(Some(st.st_size.max(0) as u64))
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(Some(0)),
        Err(e) => Err(e.into()),
    }
}

/// 物理删 Blob 半路报错时的兜底动作：先把之前已经确认删掉的 Blob 从 SQLite 销账，避免库里留幽灵记录，再把原始错误抛出去。
fn abort_delete(
    db: Option<&MetaDb>,
    confirmed: &[BlobHash],
    hash: &BlobHash,
    err: anyhow::Error,
) -> anyhow::Error {
    if let Some(Err(rec)) = db.map(|db| db.delete_unreferenced_blobs(confirmed)) {
        crate::warn_log(&format!(
            "gc: reconciliation failed after unlink error: {rec}"
        ));
    }
    err.context(format!("failed to delete blob {hash}"))
}

fn delete_stale_staging(store: &BlobStore, entries: &[(OsString, u64)]) -> Result<(usize, u64)> {
    let fd = store.staging_fd();
    let (mut deleted, mut bytes) = (0usize, 0u64);
    for (name, size) in entries {
        match sfs::unlinkat(fd, name, false) {
            Ok(()) => {
                deleted += 1;
                bytes += *size;
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok((deleted, bytes))
}

fn scan_blobs(
    store: &BlobStore,
    active: &HashSet<BlobHash>,
    now: DateTime<Utc>,
    grace: Duration,
) -> Result<(Vec<BlobHash>, u64, usize)> {
    let (mut orphans, mut bytes, mut scanned) = (Vec::new(), 0u64, 0usize);
    let root = store.blobs_fd();
    for s1 in sfs::read_dir_names(root)? {
        let l1 = s1.to_string_lossy().into_owned();
        let Some(d1) = open_shard(root, &s1, &l1)? else {
            continue;
        };
        for s2 in sfs::read_dir_names(d1.as_raw_fd())? {
            let l2 = format!("{l1}/{}", s2.to_string_lossy());
            let Some(d2) = open_shard(d1.as_raw_fd(), &s2, &l2)? else {
                continue;
            };
            for name in sfs::read_dir_names(d2.as_raw_fd())? {
                let Some((hash, st)) = blob_entry(d2.as_raw_fd(), &s1, &s2, &name)? else {
                    continue;
                };
                scanned += 1;
                if active.contains(&hash) || !expired(&st, now, grace) {
                    continue;
                }
                bytes += st.st_size.max(0) as u64;
                orphans.push(hash);
            }
        }
    }
    Ok((orphans, bytes, scanned))
}

fn blob_entry(
    fd: RawFd,
    s1: &OsStr,
    s2: &OsStr,
    name: &OsStr,
) -> Result<Option<(BlobHash, libc::stat)>> {
    let Some(hash) = name.to_str().and_then(|t| BlobHash::parse(t).ok()) else {
        return Ok(None);
    };
    let (p1, p2, _) = hash.shard_parts();
    if s1 != OsStr::new(p1) || s2 != OsStr::new(p2) {
        return Ok(None);
    }
    Ok(stat_opt(fd, name)?
        .filter(sfs::mode_is_file)
        .map(|st| (hash, st)))
}

fn scan_staging(
    store: &BlobStore,
    now: DateTime<Utc>,
    grace: Duration,
) -> Result<Vec<(OsString, u64)>> {
    let fd = store.staging_fd();
    let mut stale = Vec::new();
    for name in sfs::read_dir_names(fd)? {
        let Some(st) = stat_opt(fd, &name)? else {
            continue;
        };
        if sfs::mode_is_file(&st) && expired(&st, now, grace) {
            stale.push((name, st.st_size.max(0) as u64));
        }
    }
    Ok(stale)
}

/// 沿固定目录句柄打开 `blobs/` 下的两位十六进制分片目录；遇到非分片名或软链只打警告并跳过，绝不钻进去误删。
fn open_shard(parent: RawFd, name: &OsStr, label: &str) -> Result<Option<OwnedFd>> {
    if !is_shard_name(name) {
        crate::warn_log(&format!("gc: skipping non-shard entry blobs/{label}"));
        return Ok(None);
    }
    let err = match sfs::openat_dir_nofollow(parent, name) {
        Ok(fd) => return Ok(Some(fd)),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => e,
    };
    if !sfs::is_no_follow_error(&err) {
        return Err(err.into());
    }
    crate::warn_log(&format!(
        "gc: skipping non-directory or symlink shard blobs/{label}"
    ));
    Ok(None)
}

fn is_shard_name(name: &OsStr) -> bool {
    name.to_str()
        .is_some_and(|s| s.len() == 2 && s.bytes().all(|b| b"0123456789abcdef".contains(&b)))
}

fn stat_opt(fd: RawFd, name: &OsStr) -> Result<Option<libc::stat>> {
    sfs::fstatat_nofollow(fd, name).map(Some).or_else(|e| {
        if e.kind() == ErrorKind::NotFound {
            Ok(None)
        } else {
            Err(e.into())
        }
    })
}

fn expired(st: &libc::stat, now: DateTime<Utc>, grace: Duration) -> bool {
    DateTime::<Utc>::from_timestamp(st.st_mtime, st.st_mtime_nsec.clamp(0, 999_999_999) as u32)
        .is_some_and(|m| now.signed_duration_since(m) >= grace)
}
