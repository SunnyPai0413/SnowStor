//! 源目录只读扫描器：内置忽略规则、不跟软链遍历、冷却期判断和单次无跟随打开源文件。
//! - 管什么：把源目录里的普通文件、软链接和子目录逐个扫出来，交给 `src/ingest.rs` 攒批入库。
//! - 会改哪里：全程只读，绝不创建、修改或删除源目录里的任何文件。
//! - 防什么坑：跳过 Syncthing 临时文件/系统垃圾文件；遇到软链用 `fstatat → readlinkat → fstatat` 二次复核防扫描中途被调包。
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::ErrorKind as EK;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::{Component, Path};
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};

use crate::config::{SourceConfig, SourceMode};
use crate::fs::{self as sfs, is_no_follow_error, SourceFingerprint};
use crate::model::{EntityKind, EntityMeta};

/// 硬编码忽略规则：跳过 Syncthing 临时/状态文件和 macOS/Windows 垃圾文件，入库跳过且 Dropzone 绝不删除。
fn is_ignored_name(segment: &str) -> bool {
    segment.starts_with(".syncthing.")
        || segment.starts_with("~syncthing~")
        || segment.starts_with("._")
        || [".stfolder", ".stignore", ".stversions", ".DS_Store"].contains(&segment)
        || segment.eq_ignore_ascii_case("Thumbs.db")
}

pub fn is_ignored_path(path: &Path) -> bool {
    path.components()
        .any(|c| matches!(c, Component::Normal(n) if n.to_str().is_some_and(is_ignored_name)))
}

pub(super) struct ScannedEntry {
    pub(super) rel_path: String,
    pub(super) kind: EntityKind,
    pub(super) meta: EntityMeta,
    pub(super) size: u64,
    pub(super) mtime: DateTime<Utc>,
    pub(super) fingerprint: SourceFingerprint,
}

pub(super) struct ScannedDir {
    pub(super) rel_path: String,
    pub(super) dev: u64,
    pub(super) ino: u64,
}

#[derive(Default)]
pub(super) struct ScanSummary {
    pub(super) dirs: Vec<ScannedDir>,
    pub(super) skipped: usize,
}

pub(super) type ParentAt = Option<(OwnedFd, OsString)>;
type EntryResult = Result<ScannedEntry>;
type OpenedFile = Option<(File, SourceFingerprint)>;

fn entry_at(rel: &str, kind: EntityKind, st: &libc::stat, target: Option<&str>) -> EntryResult {
    let mtime = DateTime::<Utc>::from_timestamp(st.st_mtime, st.st_mtime_nsec as u32)
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
    let meta = EntityMeta {
        mtime: mtime.to_rfc3339_opts(SecondsFormat::Nanos, true),
        mode: st.st_mode & 0o7777,
        uid: Some(st.st_uid),
        gid: Some(st.st_gid),
        symlink_target: target.map(str::to_owned),
    };
    meta.validate(kind)?;
    let size = match kind {
        EntityKind::File => st.st_size as u64,
        _ => 0,
    };
    Ok(ScannedEntry {
        rel_path: rel.to_owned(),
        kind,
        meta,
        size,
        mtime,
        fingerprint: SourceFingerprint::from_stat(st),
    })
}

pub(super) fn is_stable(mtime: DateTime<Utc>, now: DateTime<Utc>, cooldown_secs: u64) -> bool {
    let cooldown = i64::try_from(cooldown_secs)
        .ok()
        .and_then(ChronoDuration::try_seconds);
    cooldown_secs == 0 || cooldown.is_some_and(|c| now.signed_duration_since(mtime) >= c)
}

pub(super) fn fstatat_opt(fd: RawFd, name: &OsStr) -> Result<Option<libc::stat>> {
    match sfs::fstatat_nofollow(fd, name) {
        Err(e) if e.kind() == EK::NotFound => Ok(None),
        other => Ok(Some(other?)),
    }
}

pub(super) fn readlinkat_opt(fd: RawFd, name: &OsStr) -> Result<Option<OsString>> {
    match sfs::readlinkat(fd, name) {
        Err(e) if e.kind() == EK::NotFound => Ok(None),
        other => Ok(Some(other?)),
    }
}

/// 锚定源根目录句柄；`ELOOP`（源路径本身是软链）和 `ENOTDIR`（不是目录）直接拒绝。
pub(super) fn open_source_root(path: &Path) -> Result<OwnedFd> {
    sfs::open_dir_nofollow(path).map_err(|e| match e.raw_os_error() {
        Some(libc::ELOOP) => anyhow!("source path {} is a symlink; refusing", path.display()),
        Some(libc::ENOTDIR) => anyhow!("source path {} is not a directory", path.display()),
        _ => e.into(),
    })
}

pub(super) fn scan_source(
    source: &SourceConfig,
    root_fd: RawFd,
    now: DateTime<Utc>,
    stop: &AtomicBool,
    on_entry: &mut dyn FnMut(ScannedEntry) -> Result<()>,
) -> Result<ScanSummary> {
    let mut summary = ScanSummary::default();
    walk_at(source, root_fd, "", now, stop, &mut summary, on_entry)?;
    Ok(summary)
}

/// 递归只读遍历源目录：随时检查 `stop` 停机标志；登记本轮见过的真实子目录 `(dev, ino)` 供 Dropzone 末尾安全清理空目录；
/// 软链读目标前后各查一次内核指纹防调包；非 UTF-8 路径、非 UTF-8 软链目标和无效元数据告警跳过。
/// Dropzone 文件和软链未满冷却期时留待下轮，目录仍递归扫描，清理时再检查冷却期。
fn walk_at(
    source: &SourceConfig,
    dir_fd: RawFd,
    rel_dir: &str,
    now: DateTime<Utc>,
    stop: &AtomicBool,
    summary: &mut ScanSummary,
    on_entry: &mut dyn FnMut(ScannedEntry) -> Result<()>,
) -> Result<()> {
    if stop.load(Ordering::Relaxed) {
        return Ok(());
    }
    let Some(names) = super::source_access(source, rel_dir, sfs::read_dir_names(dir_fd))? else {
        summary.skipped += 1;
        return Ok(());
    };
    for name in names {
        if stop.load(Ordering::Relaxed) {
            return Ok(());
        }
        if name.to_str().is_some_and(is_ignored_name) {
            summary.skipped += 1;
            continue;
        }
        let child = Path::new(rel_dir).join(&name);
        let Some(rel_path) = child.to_str() else {
            crate::warn_log(&format!("non-UTF-8 path; skipping: {child:?}"));
            summary.skipped += 1;
            continue;
        };
        // 只跳过无权访问的当前条目，不拦截 on_entry 或递归中上抛的仓库错误。
        macro_rules! read_source {
            ($op:expr) => {{
                let Some(value) = super::source_access(source, rel_path, $op)? else {
                    summary.skipped += 1;
                    continue;
                };
                value
            }};
        }
        let Some(stat) = read_source!(fstatat_opt(dir_fd, &name)) else {
            continue;
        };
        let mut scan_entry = |kind, st: &libc::stat, target: Option<&str>| {
            entry_at(rel_path, kind, st, target)
                .inspect_err(|err| {
                    crate::warn_log(&format!("{err:#}; skipping: {rel_path}"));
                    summary.skipped += 1;
                })
                .ok()
        };
        if sfs::mode_is_dir(&stat) {
            let child_fd = match sfs::openat_dir_nofollow(dir_fd, &name) {
                Err(e) if e.kind() == EK::NotFound => continue,
                Err(e) if is_no_follow_error(&e) => bail!("refusing to traverse {rel_path}"),
                result => read_source!(result),
            };
            let child_raw = child_fd.as_raw_fd();
            let ds = read_source!(sfs::fstat(child_raw));
            let Some(entry) = scan_entry(EntityKind::Group, &ds, None) else {
                continue;
            };
            let (dev, ino) = (ds.st_dev as u64, ds.st_ino as u64);
            summary.dirs.push(ScannedDir {
                rel_path: rel_path.to_owned(),
                dev,
                ino,
            });
            on_entry(entry)?;
            walk_at(source, child_raw, rel_path, now, stop, summary, on_entry)?;
            continue;
        }
        let entry = if sfs::mode_is_file(&stat) {
            scan_entry(EntityKind::File, &stat, None)
        } else if sfs::mode_is_symlink(&stat) {
            let fp1 = SourceFingerprint::from_stat(&stat);
            let Some(target) = read_source!(readlinkat_opt(dir_fd, &name)) else {
                continue;
            };
            let Some(stat2) = read_source!(fstatat_opt(dir_fd, &name)) else {
                continue;
            };
            if !sfs::mode_is_symlink(&stat2) || SourceFingerprint::from_stat(&stat2) != fp1 {
                crate::warn_log(&format!(
                    "symlink changed during scan; skipping: {rel_path}"
                ));
                summary.skipped += 1;
                continue;
            }
            let Ok(target) = target.into_string() else {
                crate::warn_log(&format!(
                    "non-UTF-8 symlink target for {rel_path}; skipping"
                ));
                summary.skipped += 1;
                continue;
            };
            scan_entry(EntityKind::Symlink, &stat2, Some(&target))
        } else {
            continue;
        };
        let Some(entry) = entry else { continue };
        if source.mode == SourceMode::Dropzone && !is_stable(entry.mtime, now, source.cooldown_secs)
        {
            summary.skipped += 1;
            continue;
        }
        on_entry(entry)?;
    }
    Ok(())
}

pub(super) fn open_parent_at(root_fd: RawFd, rel_path: &str) -> Result<ParentAt> {
    let parts: Vec<&str> = Path::new(rel_path)
        .components()
        .map(|c| match c {
            Component::Normal(n) => n.to_str().ok_or_else(|| anyhow!("non-UTF-8 source path")),
            _ => bail!("refusing source path with unexpected components: {rel_path}"),
        })
        .collect::<Result<_>>()?;
    let Some(&leaf) = parts.last() else {
        bail!("refusing source path without a file name: {rel_path}");
    };
    match sfs::open_parent_nofollow(root_fd, &parts) {
        Ok(fd) => Ok(Some((fd, OsString::from(leaf)))),
        Err(e) if e.kind() == EK::NotFound => Ok(None),
        Err(e) if is_no_follow_error(&e) => bail!("refusing to traverse {rel_path}: bad parent"),
        Err(e) => Err(e.into()),
    }
}

pub(super) fn open_source_file_at(root_fd: RawFd, rel_path: &str) -> Result<OpenedFile> {
    let Some((parent, leaf)) = open_parent_at(root_fd, rel_path)? else {
        return Ok(None);
    };
    let file = match sfs::openat_regular_nofollow(parent.as_raw_fd(), &leaf) {
        Ok(file) => file,
        Err(e) if e.kind() == EK::NotFound => return Ok(None),
        Err(e) if is_no_follow_error(&e) || e.kind() == EK::InvalidInput => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    let st = sfs::fstat(file.as_raw_fd())?;
    Ok(sfs::mode_is_file(&st).then(|| (file, SourceFingerprint::from_stat(&st))))
}
