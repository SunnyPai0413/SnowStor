//! POSIX filesystem primitives and local blob store.
use std::ffi::{CString, OsStr, OsString};
use std::fs::{self, File};
use std::io::{self, ErrorKind as EK, Read, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Result};
use libc::*;
use sha2::{Digest, Sha256};

use crate::model::{BlobHash, HashAlgorithm};

type Io<T> = io::Result<T>;

fn last_err() -> io::Error {
    io::Error::last_os_error()
}
fn cstr(name: &OsStr) -> Io<CString> {
    CString::new(name.as_bytes()).map_err(|_| io::Error::new(EK::InvalidInput, "NUL"))
}
fn owned(fd: c_int) -> Io<OwnedFd> {
    if fd < 0 {
        Err(last_err())
    } else {
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }
}
macro_rules! ok0 {
    ($e:expr) => {{
        let rc = unsafe { $e };
        if rc == 0 {
            Ok(())
        } else {
            Err(last_err())
        }
    }};
}
const DIR_FLAGS: c_int = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;

pub fn open_dir_nofollow(path: &Path) -> Io<OwnedFd> {
    owned(unsafe { open(cstr(path.as_os_str())?.as_ptr(), DIR_FLAGS) })
}
pub fn openat_dir_nofollow(fd: RawFd, name: &OsStr) -> Io<OwnedFd> {
    owned(unsafe { openat(fd, cstr(name)?.as_ptr(), DIR_FLAGS) })
}
pub fn fstatat_nofollow(fd: RawFd, name: &OsStr) -> Io<stat> {
    let mut st: stat = unsafe { std::mem::zeroed() };
    ok0!(fstatat(
        fd,
        cstr(name)?.as_ptr(),
        &mut st,
        AT_SYMLINK_NOFOLLOW
    ))?;
    Ok(st)
}
pub fn unlinkat(fd: RawFd, name: &OsStr, dir: bool) -> Io<()> {
    let flags = if dir { AT_REMOVEDIR } else { 0 };
    ok0!(libc::unlinkat(fd, cstr(name)?.as_ptr(), flags))
}
pub fn mkdirat(fd: RawFd, name: &OsStr, mode: u32) -> Io<()> {
    ok0!(libc::mkdirat(fd, cstr(name)?.as_ptr(), mode as mode_t))
}
pub fn renameat(a: RawFd, b: &OsStr, c: RawFd, d: &OsStr) -> Io<()> {
    let (x, y) = (cstr(b)?, cstr(d)?);
    ok0!(libc::renameat(a, x.as_ptr(), c, y.as_ptr()))
}
pub fn renameat2_noreplace(a: RawFd, b: &OsStr, c: RawFd, d: &OsStr) -> Io<()> {
    let (x, y) = (cstr(b)?, cstr(d)?);
    ok0!(libc::renameat2(
        a,
        x.as_ptr(),
        c,
        y.as_ptr(),
        RENAME_NOREPLACE
    ))
}
pub fn openat_file_nofollow(fd: RawFd, name: &OsStr) -> Io<OwnedFd> {
    let flags = O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC;
    owned(unsafe { openat(fd, cstr(name)?.as_ptr(), flags) })
}
pub fn hardlinkat(a: RawFd, b: &OsStr, c: RawFd, d: &OsStr) -> Io<()> {
    let (x, y) = (cstr(b)?, cstr(d)?);
    ok0!(linkat(a, x.as_ptr(), c, y.as_ptr(), 0))
}
pub fn symlinkat(target: &OsStr, fd: RawFd, name: &OsStr) -> Io<()> {
    let (t, n) = (cstr(target)?, cstr(name)?);
    ok0!(libc::symlinkat(t.as_ptr(), fd, n.as_ptr()))
}
pub fn readlinkat(fd: RawFd, name: &OsStr) -> Io<OsString> {
    let mut buf = [0u8; 4096];
    let ptr = buf.as_mut_ptr().cast::<c_char>();
    let len = unsafe { libc::readlinkat(fd, cstr(name)?.as_ptr(), ptr, buf.len()) };
    if len < 0 {
        return Err(last_err());
    }
    Ok(OsString::from_vec(buf[..len as usize].to_vec()))
}
pub fn dup_cloexec(fd: RawFd) -> Io<OwnedFd> {
    owned(unsafe { fcntl(fd, F_DUPFD_CLOEXEC, 0) })
}
pub fn read_dir_names(fd: RawFd) -> Io<Vec<OsString>> {
    let mut out = Vec::new();
    for entry in fs::read_dir(format!("/proc/self/fd/{fd}"))? {
        out.push(entry?.file_name());
    }
    out.sort();
    Ok(out)
}
pub fn mode_is_dir(st: &stat) -> bool {
    (st.st_mode & S_IFMT) == S_IFDIR
}
pub fn mode_is_symlink(st: &stat) -> bool {
    (st.st_mode & S_IFMT) == S_IFLNK
}
pub fn mode_is_file(st: &stat) -> bool {
    (st.st_mode & S_IFMT) == S_IFREG
}
pub fn is_no_follow_error(e: &io::Error) -> bool {
    matches!(e.raw_os_error(), Some(ELOOP) | Some(ENOTDIR))
}
pub fn ensure_same_fs(a: u64, b: u64) -> Result<()> {
    ensure!(a == b, "views/ not on same filesystem as blobs/ (EXDEV)");
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceFingerprint {
    pub dev: u64,
    pub ino: u64,
    pub size: u64,
    pub mtime_secs: i64,
    pub mtime_nanos: i64,
}
impl SourceFingerprint {
    pub fn from_stat(st: &stat) -> Self {
        Self {
            dev: st.st_dev,
            ino: st.st_ino,
            size: st.st_size as u64,
            mtime_secs: st.st_mtime,
            mtime_nanos: st.st_mtime_nsec,
        }
    }
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);
pub fn unique_temp_name(kind: &str) -> OsString {
    let n = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    let ns = since.unwrap_or_default().as_nanos();
    let name = format!(".snowstor-{kind}-{}-{ns}-{n}.tmp", std::process::id());
    OsString::from(name)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestMethod {
    Reflink,
    Copy,
    Deduplicated,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LocalIngestOptions {
    pub disable_reflink: bool,
}
struct Staging(PathBuf, File);
impl Drop for Staging {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[derive(Debug, Clone)]
pub struct BlobStore {
    data_root: PathBuf,
}
impl BlobStore {
    pub fn open(root: impl AsRef<Path>) -> Self {
        Self {
            data_root: root.as_ref().to_path_buf(),
        }
    }
    pub fn new(root: impl AsRef<Path>) -> Result<Self> {
        let store = Self::open(root);
        fs::create_dir_all(store.blobs_root())?;
        fs::create_dir_all(store.staging_root())?;
        Ok(store)
    }
    pub fn data_root(&self) -> &Path {
        &self.data_root
    }
    pub fn blobs_root(&self) -> PathBuf {
        self.data_root.join("blobs")
    }
    pub fn staging_root(&self) -> PathBuf {
        self.data_root.join("staging")
    }
    pub fn resolve_path(&self, hash: &BlobHash) -> PathBuf {
        self.blobs_root().join(hash.blob_rel_path())
    }
    fn stage(&self, hash: &BlobHash) -> Result<Staging> {
        ensure_sha256(hash)?;
        let path = self.staging_root().join(unique_temp_name("stage"));
        let c = cstr(path.as_os_str())?;
        let flags = O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC;
        let fd = unsafe { open(c.as_ptr(), flags, 0o600) };
        Ok(Staging(path, File::from(owned(fd)?)))
    }
    pub fn put_reader<R: Read>(&self, hash: &BlobHash, mut reader: R) -> Result<()> {
        let mut staging = self.stage(hash)?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = reader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            staging.1.write_all(&buf[..n])?;
        }
        finish(self, hash, staging, hasher)?;
        Ok(())
    }
    pub fn ingest_local_file(
        &self,
        hash: &BlobHash,
        source: impl AsRef<Path>,
        options: LocalIngestOptions,
    ) -> Result<IngestMethod> {
        ensure_sha256(hash)?;
        let source = source.as_ref();
        if !fs::metadata(source)?.is_file() {
            bail!("source is not a regular file");
        }
        let mut staging = self.stage(hash)?;
        let reflinked = copy_file(source, &mut staging.1, !options.disable_reflink)?;
        staging.1.seek(SeekFrom::Start(0))?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = staging.1.read(&mut buf)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        let created = finish(self, hash, staging, hasher)?;
        if !created {
            return Ok(IngestMethod::Deduplicated);
        }
        Ok(if reflinked {
            IngestMethod::Reflink
        } else {
            IngestMethod::Copy
        })
    }
    pub fn sync_filesystem(&self) -> Result<()> {
        let dir = File::open(&self.data_root)?;
        if unsafe { syncfs(dir.as_raw_fd()) } != 0 {
            bail!("syncfs failed");
        }
        Ok(())
    }
}

fn ensure_sha256(hash: &BlobHash) -> Result<()> {
    if hash.algorithm() != HashAlgorithm::Sha256 {
        bail!("unsupported hash algorithm");
    }
    Ok(())
}

fn finish(store: &BlobStore, hash: &BlobHash, staging: Staging, hasher: Sha256) -> Result<bool> {
    staging.1.sync_all()?;
    let actual = hex::encode(hasher.finalize());
    if actual != hash.hex() {
        bail!("integrity mismatch: {hash} != sha256-{actual}");
    }
    let perm = fs::Permissions::from_mode(0o444);
    staging.1.set_permissions(perm)?;
    let target = store.resolve_path(hash);
    let parent = target.parent().expect("blob path has a parent");
    fs::create_dir_all(parent)?;
    let parent_fd = File::from(open_dir_nofollow(parent)?);
    let dst = target.file_name().expect("blob path has a file name");
    match renameat2_noreplace(AT_FDCWD, staging.0.as_os_str(), parent_fd.as_raw_fd(), dst) {
        Ok(()) => {
            parent_fd.sync_all()?;
            Ok(true)
        }
        Err(e) if e.kind() == EK::AlreadyExists => {
            let st = fstatat_nofollow(parent_fd.as_raw_fd(), dst)?;
            if mode_is_file(&st) {
                Ok(false)
            } else {
                bail!("blob target is not a regular file")
            }
        }
        Err(e) => Err(e.into()),
    }
}
pub(crate) fn copy_file(src: &Path, dst: &mut File, allow_reflink: bool) -> Result<bool> {
    let mut src_file = File::open(src)?;
    const FICLONE: c_ulong = 0x4004_9409;
    if allow_reflink && unsafe { ioctl(dst.as_raw_fd(), FICLONE, src_file.as_raw_fd()) } == 0 {
        dst.sync_all()?;
        return Ok(true);
    }
    dst.set_len(0)?;
    dst.seek(SeekFrom::Start(0))?;
    std::io::copy(&mut src_file, dst)?;
    dst.sync_all()?;
    Ok(false)
}
