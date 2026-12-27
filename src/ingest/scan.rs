//! Source directory scanning, metadata extraction, and file hashing.
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{ErrorKind as EK, Read};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::time::SystemTime;

use anyhow::{anyhow, bail, Result};
use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use sha2::{Digest, Sha256};

use crate::config::SourceConfig;
use crate::fs::{self as sfs, SourceFingerprint};
use crate::ignore::is_ignored_path;
use crate::model::{BlobHash, EntityKind, EntityMeta, HashAlgorithm};

pub(super) struct ScannedEntry {
    pub rel_path: String,
    pub abs_path: PathBuf,
    pub kind: EntityKind,
    pub meta: EntityMeta,
    pub meta_json: String,
    pub size: u64,
    pub mtime: DateTime<Utc>,
    pub fingerprint: SourceFingerprint,
}

pub fn system_time_to_utc(time: SystemTime) -> DateTime<Utc> {
    DateTime::<Utc>::from(time)
}
pub fn system_time_to_rfc3339(time: SystemTime) -> String {
    DateTime::<Utc>::from(time).to_rfc3339_opts(SecondsFormat::Nanos, true)
}
fn meta_from_parts(
    mtime: DateTime<Utc>,
    mode: u32,
    uid: u32,
    gid: u32,
    symlink_target: Option<String>,
) -> EntityMeta {
    EntityMeta {
        mtime: mtime.to_rfc3339_opts(SecondsFormat::Nanos, true),
        mode: mode & 0o7777,
        uid: Some(uid),
        gid: Some(gid),
        symlink_target,
    }
}
fn utc_from_stat(st: &libc::stat) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp(st.st_mtime, st.st_mtime_nsec as u32)
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
}
fn entity_meta_from_stat(st: &libc::stat, target: Option<String>) -> EntityMeta {
    meta_from_parts(utc_from_stat(st), st.st_mode, st.st_uid, st.st_gid, target)
}
pub fn entity_meta_from_metadata(
    meta: &fs::Metadata,
    symlink_target: Option<String>,
) -> EntityMeta {
    let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    meta_from_parts(
        system_time_to_utc(modified),
        meta.permissions().mode(),
        meta.uid(),
        meta.gid(),
        symlink_target,
    )
}
pub(crate) fn hash_file(path: &Path) -> Result<(BlobHash, u64)> {
    let mut file = fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut size = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        size += n as u64;
    }
    let digest = hex::encode(hasher.finalize());
    Ok((BlobHash::new(HashAlgorithm::Sha256, &digest)?, size))
}
pub(super) fn is_stable(mtime: DateTime<Utc>, now: DateTime<Utc>, cooldown_secs: u64) -> bool {
    if cooldown_secs == 0 {
        return true;
    }
    now.signed_duration_since(mtime)
        >= ChronoDuration::seconds(cooldown_secs.min(i64::MAX as u64) as i64)
}

pub(super) fn scan_source(source: &SourceConfig) -> Result<(Vec<ScannedEntry>, usize)> {
    let root_fd = match sfs::open_dir_nofollow(&source.path) {
        Ok(fd) => fd,
        Err(e) if e.raw_os_error() == Some(libc::ELOOP) => {
            bail!(
                "source path {} is a symlink; refusing to follow it",
                source.path.display()
            )
        }
        Err(e) if e.raw_os_error() == Some(libc::ENOTDIR) => {
            bail!("source path {} is not a directory", source.path.display())
        }
        Err(e) => return Err(e.into()),
    };
    let mut entries = Vec::new();
    let mut ignored = 0usize;
    walk_source_at(
        &source.path,
        root_fd.as_raw_fd(),
        Path::new(""),
        &mut entries,
        &mut ignored,
    )?;
    Ok((entries, ignored))
}

fn walk_source_at(
    root: &Path,
    dir_fd: RawFd,
    rel_dir: &Path,
    entries: &mut Vec<ScannedEntry>,
    ignored: &mut usize,
) -> Result<()> {
    for name in sfs::read_dir_names(dir_fd)? {
        let child_rel = rel_dir.join(&name);
        if is_ignored_path(&child_rel) {
            *ignored += 1;
            continue;
        }
        let rel_path = child_rel
            .to_str()
            .ok_or_else(|| anyhow!("non-UTF-8 relative path: {}", child_rel.display()))?
            .replace(std::path::MAIN_SEPARATOR, "/");
        let abs_path = root.join(&child_rel);
        let stat = match sfs::fstatat_nofollow(dir_fd, &name) {
            Ok(s) => s,
            Err(e) if e.kind() == EK::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        if sfs::mode_is_dir(&stat) {
            let child_fd = match sfs::openat_dir_nofollow(dir_fd, &name) {
                Ok(fd) => fd,
                Err(e) if e.kind() == EK::NotFound => continue,
                Err(e) if sfs::is_no_follow_error(&e) => {
                    bail!(
                        "refusing to traverse source path {}: entry is a symlink or non-directory",
                        abs_path.display()
                    )
                }
                Err(e) => return Err(e.into()),
            };
            let ds = sfs::fstatat_nofollow(child_fd.as_raw_fd(), OsStr::new("."))?;
            let meta = entity_meta_from_stat(&ds, None);
            meta.validate(EntityKind::Group)?;
            let meta_json = meta.to_json()?;
            entries.push(ScannedEntry {
                rel_path: rel_path.clone(),
                abs_path: abs_path.clone(),
                kind: EntityKind::Group,
                meta,
                meta_json,
                size: 0,
                mtime: utc_from_stat(&ds),
                fingerprint: SourceFingerprint::from_stat(&ds),
            });
            walk_source_at(root, child_fd.as_raw_fd(), &child_rel, entries, ignored)?;
        } else if sfs::mode_is_file(&stat) {
            let meta = entity_meta_from_stat(&stat, None);
            meta.validate(EntityKind::File)?;
            let meta_json = meta.to_json()?;
            entries.push(ScannedEntry {
                rel_path,
                abs_path,
                kind: EntityKind::File,
                meta,
                meta_json,
                size: stat.st_size as u64,
                mtime: utc_from_stat(&stat),
                fingerprint: SourceFingerprint::from_stat(&stat),
            });
        } else if sfs::mode_is_symlink(&stat) {
            let target = sfs::readlinkat(dir_fd, &name)?.into_string().map_err(|_| {
                anyhow!(
                    "non-UTF-8 symlink target for {} is not supported",
                    abs_path.display()
                )
            })?;
            let meta = entity_meta_from_stat(&stat, Some(target));
            meta.validate(EntityKind::Symlink)?;
            let meta_json = meta.to_json()?;
            entries.push(ScannedEntry {
                rel_path,
                abs_path,
                kind: EntityKind::Symlink,
                meta,
                meta_json,
                size: 0,
                mtime: utc_from_stat(&stat),
                fingerprint: SourceFingerprint::from_stat(&stat),
            });
        }
    }
    Ok(())
}

pub(super) fn rel_components(rel: &Path) -> Result<Vec<OsString>> {
    rel.components()
        .map(|c| match c {
            Component::Normal(n) => Ok(n.to_os_string()),
            _ => bail!(
                "refusing source path with unexpected components: {}",
                rel.display()
            ),
        })
        .collect()
}

pub(super) fn open_source_file_at(
    root: &Path,
    rel_path: &str,
) -> Result<Option<(OwnedFd, SourceFingerprint)>> {
    let mut comps = rel_components(Path::new(rel_path))?;
    let leaf = comps
        .pop()
        .ok_or_else(|| anyhow!("refusing source path without a file name: {rel_path}"))?;
    let display = root.join(rel_path);
    let root_fd = sfs::open_dir_nofollow(root)?;
    let mut cur = root_fd;
    for name in &comps {
        cur = match sfs::openat_dir_nofollow(cur.as_raw_fd(), name) {
            Ok(fd) => fd,
            Err(e) if e.kind() == EK::NotFound => return Ok(None),
            Err(e) if sfs::is_no_follow_error(&e) => bail!(
                "refusing to read source path {}: parent {:?} is a symlink or non-directory",
                display.display(),
                name.to_string_lossy()
            ),
            Err(e) => return Err(e.into()),
        };
    }
    let file = match sfs::openat_file_nofollow(cur.as_raw_fd(), &leaf) {
        Ok(fd) => fs::File::from(fd),
        Err(e) if e.kind() == EK::NotFound => return Ok(None),
        Err(e) if e.raw_os_error() == Some(libc::ELOOP) => {
            bail!(
                "refusing to read source path {}: entry is a symlink",
                display.display()
            )
        }
        Err(e) => return Err(e.into()),
    };
    let md = file.metadata()?;
    if !md.is_file() {
        bail!(
            "refusing to read source path {}: not a regular file",
            display.display()
        );
    }
    let fingerprint = SourceFingerprint {
        dev: md.dev(),
        ino: md.ino(),
        size: md.size(),
        mtime_secs: md.mtime(),
        mtime_nanos: md.mtime_nsec(),
    };
    Ok(Some((file.into(), fingerprint)))
}

#[cfg(target_os = "linux")]
pub(super) fn pinned_fd_path(fd: RawFd) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{fd}"))
}
#[cfg(not(target_os = "linux"))]
pub(super) fn pinned_fd_path(fd: RawFd) -> PathBuf {
    PathBuf::from(format!("/dev/fd/{fd}"))
}
