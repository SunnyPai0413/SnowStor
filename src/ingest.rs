//! 本地文件入库引擎：统一处理 `dropzone`（导完删源）和 `mirror`（只读同步）两种模式。
//! - 管什么：把配置里的源目录扫一遍，文件去重落盘、按批刷盘并写入 SQLite，再增量刷新受影响的只读视图。
//! - 会改哪里：写 `<data_root>/staging/` → `<data_root>/blobs/`，写 SQLite（实体/版本/树挂载/线索/Mirror 状态），
//!   更新 `<data_root>/views/`；**只有 `dropzone` 模式**会在批次落盘提交后删掉已入库的源文件和空子目录。
//! - 绝不会碰什么：`mirror` 模式绝不修改、改权、硬链接或删除源目录任何东西；
//!   `dropzone` 绝不在源目录生成临时/隔离文件，删源前只要发现文件被动过立刻停手保留。
use std::collections::{BTreeSet, HashSet};
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::os::fd::{AsRawFd, RawFd};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{bail, Context, Result};
use chrono::Utc;

use crate::config::{AppConfig, SourceConfig, SourceMode};
use crate::db::MetaDb;
use crate::fs::{self as sfs, BlobStore, IngestMethod, LocalIngestOptions, SourceFingerprint};
use crate::materialize::materialize_tree;
use crate::model::{BlobHash, EntityKind, EntityMeta, IngestBatchItem, IngestClueInput};

mod scan;
pub use scan::is_ignored_path;
use scan::{
    fstatat_opt, open_parent_at, open_source_file_at, open_source_root, readlinkat_opt,
    scan_source, ScannedDir, ScannedEntry,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceIngestReport {
    pub source_id: String,
    pub mode: SourceMode,
    pub tree: String,
    pub files_ingested: usize,
    pub files_deduped: usize,
    pub files_skipped: usize,
    pub symlinks_ingested: usize,
    pub empty_dirs_ingested: usize,
    pub batches_committed: usize,
    pub sources_deleted: usize,
    pub delete_warnings: usize,
    pub materialized: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestReport {
    pub sources: Vec<SourceIngestReport>,
}

struct PendingDelete(String, SourceFingerprint, Option<String>);

enum UnlinkOutcome {
    Removed,
    Missing,
    Changed,
}

use UnlinkOutcome::{Changed, Missing, Removed};

struct IngestRun<'a> {
    source: &'a SourceConfig,
    db: &'a MetaDb,
    store: &'a BlobStore,
    root_fd: RawFd,
    before_unlink: &'a mut dyn FnMut(&Path),
    report: SourceIngestReport,
    items: Vec<IngestBatchItem>,
    deletes: Vec<PendingDelete>,
    bytes: u64,
    deduped_files: usize,
    affected_trees: BTreeSet<String>,
    verified_blobs: HashSet<BlobHash>,
}

impl IngestRun<'_> {
    /// Mirror 模式快速跳过判断：不只看 `(size, mtime)` 没变，还要确认硬盘上的 Blob 真的还在、
    /// 且目标树上挂着的还是同类型实体和同一个哈希，防止 Blob 被外力删掉或文件被换成软链时误跳过。
    fn should_skip_mirror(&self, entry: &ScannedEntry) -> Result<bool> {
        if self.source.mode != SourceMode::Mirror {
            return Ok(false);
        }
        let (tree, rel) = (&self.source.tree, &entry.rel_path);
        if entry.kind == EntityKind::File {
            let Some(state) = self.db.get_mirror_state(&self.source.id, rel)? else {
                return Ok(false);
            };
            let exists = self.store.blob_exists(&state.blob_hash)?;
            if state.size != entry.size || state.mtime != entry.mtime || !exists {
                return Ok(false);
            }
            let Some((kind, blob_hash, _)) = self.db.get_mirror_tree_entry(tree, rel)? else {
                return Ok(false);
            };
            return Ok(kind == EntityKind::File && blob_hash.as_ref() == Some(&state.blob_hash));
        }
        let Some((kind, blob_hash, meta_json)) = self.db.get_mirror_tree_entry(tree, rel)? else {
            return Ok(false);
        };
        let meta = EntityMeta::from_json_validated(&meta_json, kind)?;
        Ok(kind == entry.kind && blob_hash.is_none() && meta == entry.meta)
    }

    fn skip(&mut self, warning: Option<String>) -> Result<()> {
        if let Some(message) = warning {
            crate::warn_log(&message);
        }
        self.report.files_skipped += 1;
        Ok(())
    }

    fn delete_warning(&mut self, path: &Path, reason: &str) {
        self.report.delete_warnings += 1;
        crate::warn_log(&format!("{reason}: {}", path.display()));
    }

    /// 处理扫描到的单条文件/软链/空目录的主流程：
    /// 1. Mirror 模式下若状态完全没变，直接跳过。
    /// 2. 普通文件通过固定源目录句柄单次 `O_NOFOLLOW` 打开，读前读后各核对一次内核指纹（防读到一半被外部改写）。
    /// 3. 算 SHA-256 并调 `ingest_open_file` 把内容落进 `blobs/`（Dropzone 若命中已有去重 Blob 且本轮还没验过，
    ///    会强制重读核验旧 Blob 没坏，避免坏 Blob 导致唯一健康源被删）。
    /// 4. 把记录攒进本批待提交列表（Dropzone 同时登记待删清单，此时还不写库也不删源）。
    /// 5. 攒够批次文件数或字节上限，立刻调 `flush_batch` 落盘提交。
    ///
    /// 中途报错或断电状态：未进入 `flush_batch` 前 SQLite 未提交、源文件全部完好；最多只在 `blobs/` 留下已校验好的只读 Blob，下轮可去重或由 GC 清理。
    fn process_entry(&mut self, entry: ScannedEntry) -> Result<()> {
        if self.should_skip_mirror(&entry)? {
            return self.skip(None);
        }
        let rel_path = entry.rel_path;
        let kind = entry.kind;
        let dropzone = self.source.mode == SourceMode::Dropzone;
        let mirror_file = self.source.mode == SourceMode::Mirror && kind == EntityKind::File;
        let mut item = IngestBatchItem {
            tree_name: self.source.tree.clone(),
            virtual_path: rel_path.clone(),
            kind,
            blob_hash: None,
            blob_size: None,
            meta_json: entry.meta.to_json()?,
            source_id: mirror_file.then(|| self.source.id.clone()),
            rel_path: mirror_file.then(|| rel_path.clone()),
            clue: None,
        };
        if kind == EntityKind::File {
            let abs = self.source.path.join(&rel_path);
            let Some((mut file, fp)) = open_source_file_at(self.root_fd, &rel_path)? else {
                return self.skip(Some(format!("source disappeared: {}", abs.display())));
            };
            if fp != entry.fingerprint {
                return self.skip(Some(format!("changed before read: {}", abs.display())));
            }
            let (hash, size) = sfs::hash_file_sha256(&mut file)?;
            let st = sfs::fstat(file.as_raw_fd())?;
            let after_fp = SourceFingerprint::from_stat(&st);
            if !sfs::mode_is_file(&st) || after_fp != entry.fingerprint || size != entry.size {
                return self.skip(Some(format!("changed during read: {}", abs.display())));
            }
            let verify = dropzone && !self.verified_blobs.contains(&hash);
            let opts = LocalIngestOptions {
                verify_existing_hash: verify,
                ..Default::default()
            };
            let outcome = self.store.ingest_open_file(&file, &hash, opts)?;
            drop(file);
            if outcome.method == IngestMethod::Deduplicated {
                self.deduped_files += 1;
                if verify {
                    self.db.mark_blob_verified(&hash)?;
                }
            }
            if dropzone {
                self.verified_blobs.insert(hash.clone());
            }
            (item.blob_hash, item.blob_size) = (Some(hash), Some(size));
            item.clue = Some(IngestClueInput {
                source_host: self.source.source_host.clone(),
                orig_path: abs.to_string_lossy().into_owned(),
                mtime: entry.mtime,
            });
            self.bytes = self.bytes.saturating_add(entry.size);
        }
        if dropzone && kind != EntityKind::Group {
            let target = entry.meta.symlink_target;
            let delete = PendingDelete(rel_path.clone(), entry.fingerprint, target);
            self.deletes.push(delete);
        }
        self.items.push(item);
        if self.items.len() as u64 >= self.source.batch_max_files
            || self.bytes >= self.source.batch_max_bytes
        {
            self.flush_batch()?;
        }
        Ok(())
    }

    /// 提交当前攒满的一批入库数据（决定“什么时候才能安全删源文件”的关键边界）：
    /// 1. 先对 `blobs/` 所在文件系统执行一次 `syncfs`，确保整批 Blob 真正落到物理磁盘。
    /// 2. 在单个 SQLite 事务内原子写入整批实体、版本、树挂载、线索和 Mirror 状态，并收集所有受影响的树名（含多树共享实体）。
    /// 3. 只有第 1、2 步全部成功后，Dropzone 才逐个复核并删除本批源文件（提交完立刻删，避免后续批次失败导致这批下轮重复入库）。
    ///
    /// 中途报错或断电状态：第 1 或第 2 步失败，数据库整批回滚且源文件一个不删；
    /// 第 2 步提交后若突然断电只删了一半源文件，数据已安全在库和 `blobs/` 里，下轮重扫会去重并补删残余源文件。
    fn flush_batch(&mut self) -> Result<()> {
        if self.items.is_empty() {
            return Ok(());
        }
        self.store.syncfs()?;
        let items = std::mem::take(&mut self.items);
        let batch_res = self.db.ingest_batch(&items)?;
        self.affected_trees.extend(batch_res.affected_trees);
        self.report.batches_committed += 1;
        self.report.files_deduped += self.deduped_files;
        let count = |kind| items.iter().filter(|i| i.kind == kind).count();
        self.report.files_ingested += count(EntityKind::File);
        self.report.symlinks_ingested += count(EntityKind::Symlink);
        self.report.empty_dirs_ingested += count(EntityKind::Group);
        let deletes = std::mem::take(&mut self.deletes);
        if self.source.mode == SourceMode::Dropzone {
            for pending in deletes {
                let abs = self.source.path.join(&pending.0);
                (self.before_unlink)(&abs);
                match unlink_source_if_unchanged(self.root_fd, &pending) {
                    Ok(Removed) => self.report.sources_deleted += 1,
                    Ok(Changed) => self.delete_warning(&abs, "source changed; refusing to delete"),
                    Ok(Missing) => self.delete_warning(&abs, "source disappeared before unlink"),
                    Err(err) => self.delete_warning(&abs, &format!("refusing to delete: {err}")),
                }
            }
        }
        self.bytes = 0;
        self.deduped_files = 0;
        Ok(())
    }
}

/// Dropzone 删源前的最后一道保险：确认源文件从扫描到现在丝毫没被动过，才允许删掉。
/// 1. 从固定的源根目录句柄逐级无跟随打开父目录。
/// 2. 软链核对“stat 指纹 → 读软链目标文本 → 再 stat 指纹”；普通文件核对“无跟随打开 → fd fstat → 名字再 fstatat”，
///    只要设备号/inode/大小/mtime/目标有一处对不上就立刻返回 `Changed` 拒绝删除。
/// 3. 全都吻合才调用 `unlinkat` 只删名字；若极短窗口内被换成目录（内核返回 `EISDIR`），同样按变化保留。
///
/// 中途报错或断电状态：宁可多留一份文件并发告警，也绝不误删外部刚写入的新内容。
fn unlink_source_if_unchanged(root_fd: RawFd, pending: &PendingDelete) -> Result<UnlinkOutcome> {
    let PendingDelete(rel_path, fp, symlink) = pending;
    let Some((parent_fd, leaf)) = open_parent_at(root_fd, rel_path)? else {
        return Ok(Missing);
    };
    let parent = parent_fd.as_raw_fd();
    if let Some(expected) = symlink.as_deref() {
        let Some(initial) = fstatat_opt(parent, &leaf)? else {
            return Ok(Missing);
        };
        if !sfs::mode_is_symlink(&initial) || SourceFingerprint::from_stat(&initial) != *fp {
            return Ok(Changed);
        }
        let Some(target) = readlinkat_opt(parent, &leaf)? else {
            return Ok(Missing);
        };
        if target.as_os_str() != OsStr::new(expected) {
            return Ok(Changed);
        }
        let Some(latest) = fstatat_opt(parent, &leaf)? else {
            return Ok(Missing);
        };
        if !sfs::mode_is_symlink(&latest) || SourceFingerprint::from_stat(&latest) != *fp {
            return Ok(Changed);
        }
    } else {
        let file_fd = match sfs::openat_regular_nofollow(parent, &leaf) {
            Ok(fd) => fd,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Missing),
            Err(err) if sfs::is_no_follow_error(&err) || err.kind() == ErrorKind::InvalidInput => {
                return Ok(Changed)
            }
            Err(err) => return Err(err.into()),
        };
        let fd_stat = sfs::fstat(file_fd.as_raw_fd())?;
        if !sfs::mode_is_file(&fd_stat) || SourceFingerprint::from_stat(&fd_stat) != *fp {
            return Ok(Changed);
        }
        let Some(latest) = fstatat_opt(parent, &leaf)? else {
            return Ok(Missing);
        };
        if !sfs::mode_is_file(&latest) || SourceFingerprint::from_stat(&latest) != *fp {
            return Ok(Changed);
        }
        drop(file_fd);
    }
    match sfs::unlinkat(parent, &leaf, false) {
        Ok(()) => Ok(Removed),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(Missing),
        // 复核到 unlink 极短瞬间若原文件被换成了目录，Linux 会报 `EISDIR`，直接视为已变化不删。
        Err(err) if err.raw_os_error() == Some(libc::EISDIR) => Ok(Changed),
        Err(err) => Err(err.into()),
    }
}

/// 仅按深度从深到浅清理“本轮扫描登记过”的非忽略子目录，绝不重新扫盘去误删扫描期间新创建的空目录。
fn cleanup_scanned_dirs(root_fd: RawFd, root: &Path, dirs: &mut [ScannedDir]) {
    dirs.sort_by_key(|d| std::cmp::Reverse(d.rel_path.matches('/').count()));
    for dir in dirs
        .iter()
        .filter(|d| !is_ignored_path(Path::new(&d.rel_path)))
    {
        if let Err(err) = remove_scanned_dir(root_fd, root, dir) {
            let path = root.join(&dir.rel_path);
            crate::warn_log(&format!("cleanup failed {}: {err}", path.display()));
        }
    }
}

fn remove_scanned_dir(root_fd: RawFd, root: &Path, dir: &ScannedDir) -> Result<()> {
    let path = root.join(&dir.rel_path);
    let Some((parent_fd, leaf)) = open_parent_at(root_fd, &dir.rel_path)? else {
        return Ok(());
    };
    let parent = parent_fd.as_raw_fd();
    let child_fd = match sfs::openat_dir_nofollow(parent, &leaf) {
        Ok(fd) => fd,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) if sfs::is_no_follow_error(&err) => {
            crate::warn_log(&format!("refusing replaced dir: {}", path.display()));
            return Ok(());
        }
        Err(err) => return Err(err.into()),
    };
    let child_stat = sfs::fstat(child_fd.as_raw_fd())?;
    drop(child_fd);
    if child_stat.st_dev as u64 != dir.dev || child_stat.st_ino as u64 != dir.ino {
        return Ok(());
    }
    match sfs::unlinkat(parent, &leaf, true) {
        Ok(()) => {}
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        // 目录非空（例如里面还有忽略文件、没过冷却期或被保留的源文件）时内核返回 `ENOTEMPTY`/`EEXIST`，跳过即可。
        Err(err) if matches!(err.raw_os_error(), Some(libc::ENOTEMPTY | libc::EEXIST)) => {}
        Err(err) if sfs::is_no_follow_error(&err) => {
            crate::warn_log(&format!("refusing replaced dir: {}", path.display()));
        }
        Err(err) => crate::warn_log(&format!("remove dir failed {}: {err}", path.display())),
    }
    Ok(())
}

/// 单个数据源完整一轮入库的主流程：
/// 1. 先检查目标树是否已在 SQLite 建好，并无跟随锚定源根目录句柄。
/// 2. 扫描源目录，把符合冷却期的条目逐个喂给 `process_entry`（中途随时响应 `stop` 停止信号）。
/// 3. 扫完后立刻调 `flush_batch` 提交最后一批尾数（Dropzone 同步安全删掉这批源）。
/// 4. Dropzone 按深度逆序清理本轮确认过的空子目录（Mirror 跳过此步）。
/// 5. 仅当本轮真的有入库变更时，按受影响树集合去重刷新 `views/`（Mirror 空轮询完全不碰 `views/`）。
///
/// 中途报错或断电状态：哪怕第 5 步投影失败，前面已提交的 Blob 与 SQLite 均已落盘安全，重跑 `snow materialize` 即可补建视图。
fn ingest_source_inner(
    db: &MetaDb,
    store: &BlobStore,
    source: &SourceConfig,
    stop: &AtomicBool,
    before_unlink: &mut dyn FnMut(&Path),
) -> Result<SourceIngestReport> {
    if db.get_tree_by_name(&source.tree)?.is_none() {
        bail!("{} does not exist (source {})", source.tree, source.id);
    }
    let root_fd = open_source_root(&source.path)?;
    let now = Utc::now();
    let mut run = IngestRun {
        source,
        db,
        store,
        root_fd: root_fd.as_raw_fd(),
        before_unlink,
        report: SourceIngestReport {
            source_id: source.id.clone(),
            mode: source.mode,
            tree: source.tree.clone(),
            ..Default::default()
        },
        items: Vec::new(),
        deletes: Vec::new(),
        bytes: 0,
        deduped_files: 0,
        affected_trees: BTreeSet::new(),
        verified_blobs: HashSet::new(),
    };
    let mut on_entry = |entry| run.process_entry(entry);
    let mut summary = scan_source(source, root_fd.as_raw_fd(), now, stop, &mut on_entry)?;
    run.report.files_skipped += summary.skipped;
    run.flush_batch()?;
    if source.mode == SourceMode::Dropzone {
        cleanup_scanned_dirs(root_fd.as_raw_fd(), &source.path, &mut summary.dirs);
    }
    for tree in &run.affected_trees {
        materialize_tree(db, store, tree, false)
            .context("incremental materialize failed after ingest commit")?;
    }
    run.report.materialized = !run.affected_trees.is_empty();
    Ok(run.report)
}

pub fn ingest_source(
    db: &MetaDb,
    store: &BlobStore,
    source: &SourceConfig,
) -> Result<SourceIngestReport> {
    ingest_source_inner(db, store, source, &AtomicBool::new(false), &mut |_| {})
}

pub fn ingest_all_with_stop(
    db: &MetaDb,
    store: &BlobStore,
    config: &AppConfig,
    stop: &AtomicBool,
) -> Result<IngestReport> {
    let mut report = IngestReport::default();
    for source in &config.sources {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let item = ingest_source_inner(db, store, source, stop, &mut |_| {})?;
        report.sources.push(item);
    }
    Ok(report)
}

pub fn ingest_all(db: &MetaDb, store: &BlobStore, config: &AppConfig) -> Result<IngestReport> {
    ingest_all_with_stop(db, store, config, &AtomicBool::new(false))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, FileTimes, OpenOptions};
    use std::time::{Duration, SystemTime};

    fn write_file(path: &Path, bytes: &[u8]) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, bytes).unwrap();
    }

    fn set_old_mtime(path: &Path) {
        let file = OpenOptions::new().write(true).open(path).unwrap();
        file.set_times(FileTimes::new().set_modified(SystemTime::now() - Duration::from_secs(120)))
            .unwrap();
    }

    fn dropzone(id: &str, tree: &str, path: &Path) -> SourceConfig {
        SourceConfig {
            id: id.to_string(),
            mode: SourceMode::Dropzone,
            tree: tree.to_string(),
            path: path.to_path_buf(),
            cooldown_secs: 0,
            ..Default::default()
        }
    }

    #[test]
    fn dropzone_preserves_source_changed_between_commit_and_unlink() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let data_root = root.join("data");
        let store = BlobStore::new(&data_root).unwrap();
        let db = MetaDb::open_in_memory(None).unwrap();
        db.create_tree("main").unwrap();
        let src = root.join("toctou");
        fs::create_dir_all(&src).unwrap();
        let modified = src.join("modified.txt");
        let replaced = src.join("replaced.txt");
        let removed = src.join("removed.txt");
        write_file(&modified, b"orig-modified");
        write_file(&replaced, b"orig-replaced");
        write_file(&removed, b"orig-removed");
        for path in [&modified, &replaced, &removed] {
            set_old_mtime(path);
        }
        let source = dropzone("toctou", "main", &src);
        let stop = AtomicBool::new(false);
        let mut calls = 0usize;
        let (result, warnings) = crate::capture_warnings(|| {
            ingest_source_inner(&db, &store, &source, &stop, &mut |path: &Path| {
                calls += 1;
                match path.file_name().and_then(|n| n.to_str()) {
                    Some("modified.txt") => {
                        fs::write(path, b"new-modified-content-longer").unwrap();
                        set_old_mtime(path);
                    }
                    Some("replaced.txt") => {
                        let temp = path.with_extension("replacement");
                        write_file(&temp, b"new-replaced-content");
                        fs::rename(&temp, path).unwrap();
                    }
                    Some("removed.txt") => fs::remove_file(path).unwrap(),
                    other => panic!("unexpected hook path: {other:?}"),
                }
            })
        });
        let report = result.unwrap();
        assert_eq!(calls, 3);
        assert_eq!(report.files_ingested, 3);
        assert_eq!(report.sources_deleted, 0);
        assert_eq!(report.delete_warnings, 3);
        assert!(report.materialized);
        let has = |s: &str| warnings.iter().any(|w| w.contains(s));
        assert!(has("source changed; refusing to delete"));
        assert!(has("source disappeared before unlink"));
        assert_eq!(fs::read(&modified).unwrap(), b"new-modified-content-longer");
        assert_eq!(fs::read(&replaced).unwrap(), b"new-replaced-content");
        assert!(!removed.exists());
        let leftover = fs::read_dir(&src).unwrap().any(|e| {
            let name = e.unwrap().file_name();
            name.to_string_lossy().starts_with(".snowstor-")
        });
        assert!(!leftover, "dropzone must not leave temp files");
        let view_root = data_root.join("views").join("main");
        let read_view = |name: &str| fs::read(view_root.join(name)).unwrap();
        assert_eq!(read_view("modified.txt"), b"orig-modified");
        assert_eq!(read_view("replaced.txt"), b"orig-replaced");

        let report = ingest_source(&db, &store, &source).unwrap();
        assert_eq!(report.files_ingested, 2);
        assert_eq!(report.sources_deleted, 2);
        assert_eq!(report.delete_warnings, 0);
        assert!(!modified.exists() && !replaced.exists());
        assert_eq!(read_view("modified.txt"), b"new-modified-content-longer");
        assert_eq!(read_view("replaced.txt"), b"new-replaced-content");
    }
}
