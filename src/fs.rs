//! POSIX filesystem primitives and local blob store.
use std::ffi::{CString, OsStr, OsString};
use std::fs::{self, File};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, ensure, Result};
use libc::{
    LOCK_EX, LOCK_SH, O_CLOEXEC, O_CREAT, O_DIRECTORY, O_EXCL, O_NOFOLLOW, O_NONBLOCK, O_RDONLY,
    O_RDWR,
};
use sha2::{Digest, Sha256};

use crate::model::{BlobHash, HashAlgorithm};

const DIR_FLAGS: libc::c_int = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
// O_NONBLOCK keeps a FIFO/device leaf from blocking `open` before the fstat type check.
const FILE_FLAGS: libc::c_int = O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC;
const TEMP_FLAGS: libc::c_int = O_CREAT | O_EXCL | O_RDWR | O_NOFOLLOW | O_CLOEXEC;
const FICLONE: libc::c_ulong = 0x4004_9409;
const COPY_BUF_LEN: usize = 64 * 1024;

fn io_err(kind: ErrorKind, msg: &'static str) -> io::Error {
    io::Error::new(kind, msg)
}
fn retry_eintr<T>(mut f: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match f() {
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            other => return other,
        }
    }
}
fn sys_retry(mut f: impl FnMut() -> libc::c_int) -> io::Result<libc::c_int> {
    retry_eintr(|| {
        let rc = f();
        (rc >= 0).then_some(rc).ok_or_else(io::Error::last_os_error)
    })
}
fn cstr(name: &OsStr) -> io::Result<CString> {
    CString::new(name.as_bytes())
        .map_err(|_| io_err(ErrorKind::InvalidInput, "path contains NUL byte"))
}
/// Reject empty names, `.`, `..`, embedded `/`, and NUL bytes for every `*at` primitive.
fn component_cstr(name: &OsStr) -> io::Result<CString> {
    let b = name.as_bytes();
    let bad = b.is_empty() || b == b"." || b == b".." || b.contains(&b'/') || b.contains(&0);
    if bad {
        return Err(io_err(ErrorKind::InvalidInput, "invalid path component"));
    }
    cstr(name)
}
fn owned(fd: libc::c_int) -> io::Result<OwnedFd> {
    (fd >= 0)
        .then(|| unsafe { OwnedFd::from_raw_fd(fd) })
        .ok_or_else(io::Error::last_os_error)
}
fn read_buf<R: Read + ?Sized>(reader: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    retry_eintr(|| reader.read(buf))
}
/// Single-pass 64 KiB stream from offset 0, returning `(sha256 hex, size)`.
fn stream(
    mut read: impl FnMut(&mut [u8], u64) -> io::Result<usize>,
    mut write: impl FnMut(&[u8], u64) -> io::Result<()>,
) -> io::Result<(String, u64)> {
    let mut hasher = Sha256::new();
    let mut buf = [0u8; COPY_BUF_LEN];
    let mut offset = 0u64;
    loop {
        let n = read(&mut buf, offset)?;
        if n == 0 {
            break;
        }
        write(&buf[..n], offset)?;
        hasher.update(&buf[..n]);
        offset += n as u64;
    }
    Ok((hex::encode(hasher.finalize()), offset))
}
fn stream_fd(src: &File, dst: &File) -> io::Result<(String, u64)> {
    dst.set_len(0)?;
    stream(
        |b, o| retry_eintr(|| src.read_at(b, o)),
        |b, o| dst.write_all_at(b, o),
    )
}
fn clone_fd(src: &File, dst: &File) -> bool {
    // FICLONE clones the whole source into dst; any failure falls back to a streaming copy.
    unsafe { libc::ioctl(dst.as_raw_fd(), FICLONE, src.as_raw_fd()) == 0 }
}
fn ensure_regular(file: &File) -> io::Result<()> {
    mode_is_file(&fstat(file.as_raw_fd())?)
        .then_some(())
        .ok_or_else(|| io_err(ErrorKind::InvalidInput, "not a regular file"))
}
pub(crate) fn open_dir_nofollow(path: &Path) -> io::Result<OwnedFd> {
    let c = cstr(path.as_os_str())?;
    owned(unsafe { libc::open(c.as_ptr(), DIR_FLAGS) })
}
pub(crate) fn openat_dir_nofollow(fd: RawFd, name: &OsStr) -> io::Result<OwnedFd> {
    let c = component_cstr(name)?;
    owned(unsafe { libc::openat(fd, c.as_ptr(), DIR_FLAGS) })
}
pub(crate) fn openat_regular_nofollow(fd: RawFd, name: &OsStr) -> io::Result<File> {
    let c = component_cstr(name)?;
    let file = File::from(owned(unsafe { libc::openat(fd, c.as_ptr(), FILE_FLAGS) })?);
    ensure_regular(&file)?;
    Ok(file)
}
pub(crate) fn open_regular_nofollow(path: &Path) -> io::Result<File> {
    let c = cstr(path.as_os_str())?;
    let file = File::from(owned(unsafe { libc::open(c.as_ptr(), FILE_FLAGS) })?);
    ensure_regular(&file)?;
    Ok(file)
}
pub(crate) fn open_or_create_dir_chain(fd: RawFd, dirs: &[&str], mode: u32) -> io::Result<OwnedFd> {
    let mut cur = dup_cloexec(fd)?;
    for &component in dirs {
        let name = OsStr::new(component);
        match mkdirat(cur.as_raw_fd(), name, mode) {
            Err(err) if err.kind() != ErrorKind::AlreadyExists => return Err(err),
            _ => {}
        }
        cur = openat_dir_nofollow(cur.as_raw_fd(), name)?;
    }
    Ok(cur)
}
/// Open the parent directory of the relative path `rel_components` (the last component is the leaf).
pub(crate) fn open_parent_nofollow(root: RawFd, rel_components: &[&str]) -> io::Result<OwnedFd> {
    let Some((_, parents)) = rel_components.split_last() else {
        return Err(io_err(ErrorKind::InvalidInput, "empty relative path"));
    };
    let mut cur = dup_cloexec(root)?;
    for &component in parents {
        cur = openat_dir_nofollow(cur.as_raw_fd(), OsStr::new(component))?;
    }
    Ok(cur)
}
pub(crate) fn fstat(fd: RawFd) -> io::Result<libc::stat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    sys_retry(|| unsafe { libc::fstat(fd, &mut st) })?;
    Ok(st)
}
pub(crate) fn fstatat_nofollow(fd: RawFd, name: &OsStr) -> io::Result<libc::stat> {
    let c = component_cstr(name)?;
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    sys_retry(|| unsafe { libc::fstatat(fd, c.as_ptr(), &mut st, libc::AT_SYMLINK_NOFOLLOW) })?;
    Ok(st)
}
pub(crate) fn unlinkat(fd: RawFd, name: &OsStr, is_dir: bool) -> io::Result<()> {
    let c = component_cstr(name)?;
    let flags = if is_dir { libc::AT_REMOVEDIR } else { 0 };
    sys_retry(|| unsafe { libc::unlinkat(fd, c.as_ptr(), flags) }).map(|_| ())
}
pub(crate) fn mkdirat(fd: RawFd, name: &OsStr, mode: u32) -> io::Result<()> {
    let c = component_cstr(name)?;
    sys_retry(|| unsafe { libc::mkdirat(fd, c.as_ptr(), mode as libc::mode_t) }).map(|_| ())
}
fn renameat2(a: RawFd, an: &OsStr, b: RawFd, bn: &OsStr, flags: libc::c_uint) -> io::Result<()> {
    let (an, bn) = (component_cstr(an)?, component_cstr(bn)?);
    let (ap, bp) = (an.as_ptr(), bn.as_ptr());
    sys_retry(|| unsafe { libc::renameat2(a, ap, b, bp, flags) }).map(|_| ())
}
pub(crate) fn renameat(a: RawFd, an: &OsStr, b: RawFd, bn: &OsStr) -> io::Result<()> {
    renameat2(a, an, b, bn, 0)
}
pub(crate) fn renameat2_noreplace(a: RawFd, an: &OsStr, b: RawFd, bn: &OsStr) -> io::Result<()> {
    renameat2(a, an, b, bn, libc::RENAME_NOREPLACE)
}
pub(crate) fn hardlinkat(old_fd: RawFd, old: &OsStr, new_fd: RawFd, new: &OsStr) -> io::Result<()> {
    let (old_c, new_c) = (component_cstr(old)?, component_cstr(new)?);
    let (o, n) = (old_c.as_ptr(), new_c.as_ptr());
    sys_retry(|| unsafe { libc::linkat(old_fd, o, new_fd, n, 0) }).map(|_| ())
}
pub(crate) fn symlinkat(target: &OsStr, dir_fd: RawFd, name: &OsStr) -> io::Result<()> {
    let target_c = cstr(target)?;
    let name_c = component_cstr(name)?;
    sys_retry(|| unsafe { libc::symlinkat(target_c.as_ptr(), dir_fd, name_c.as_ptr()) }).map(|_| ())
}
pub(crate) fn readlinkat(dir_fd: RawFd, name: &OsStr) -> io::Result<OsString> {
    let c = component_cstr(name)?;
    let mut buf = vec![0u8; 4096];
    loop {
        let ptr = buf.as_mut_ptr().cast::<libc::c_char>();
        let len = sys_retry(|| unsafe {
            libc::readlinkat(dir_fd, c.as_ptr(), ptr, buf.len()) as libc::c_int
        })? as usize;
        if len < buf.len() {
            buf.truncate(len);
            return Ok(OsString::from_vec(buf));
        }
        if buf.len() >= 64 * 1024 {
            return Err(io::Error::from_raw_os_error(libc::ENAMETOOLONG));
        }
        buf.resize(buf.len() * 2, 0);
    }
}
pub(crate) fn dup_cloexec(fd: RawFd) -> io::Result<OwnedFd> {
    owned(unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) })
}
pub(crate) fn read_dir_names(dir_fd: RawFd) -> io::Result<Vec<OsString>> {
    let mut names = fs::read_dir(format!("/proc/self/fd/{dir_fd}"))?
        .map(|e| e.map(|e| e.file_name()))
        .collect::<io::Result<Vec<_>>>()?;
    names.sort();
    Ok(names)
}
pub(crate) fn fchmod_fd(fd: RawFd, mode: u32) -> io::Result<()> {
    sys_retry(|| unsafe { libc::fchmod(fd, mode as libc::mode_t) }).map(|_| ())
}
pub(crate) fn futimens_fd(fd: RawFd, secs: i64, nsec: i64) -> io::Result<()> {
    let mut ts: libc::timespec = unsafe { std::mem::zeroed() };
    ts.tv_sec = secs as _;
    ts.tv_nsec = nsec as _;
    sys_retry(|| unsafe { libc::futimens(fd, [ts, ts].as_ptr()) }).map(|_| ())
}
pub(crate) fn flock_fd(fd: RawFd, exclusive: bool) -> io::Result<()> {
    let op = if exclusive { LOCK_EX } else { LOCK_SH };
    sys_retry(|| unsafe { libc::flock(fd, op) }).map(|_| ())
}
pub(crate) fn mode_is_dir(st: &libc::stat) -> bool {
    (st.st_mode & libc::S_IFMT) == libc::S_IFDIR
}
pub(crate) fn mode_is_symlink(st: &libc::stat) -> bool {
    (st.st_mode & libc::S_IFMT) == libc::S_IFLNK
}
pub(crate) fn mode_is_file(st: &libc::stat) -> bool {
    (st.st_mode & libc::S_IFMT) == libc::S_IFREG
}
pub(crate) fn is_no_follow_error(err: &io::Error) -> bool {
    matches!(err.raw_os_error(), Some(libc::ELOOP) | Some(libc::ENOTDIR))
}
pub fn ensure_same_fs(a: &Path, b: &Path) -> Result<()> {
    let dev = |p: &Path| {
        fs::metadata(p)
            .map(|m| m.dev())
            .map_err(|err| anyhow!("failed to stat {}: {err}", p.display()))
    };
    if dev(a)? != dev(b)? {
        let (a, b) = (a.display(), b.display());
        bail!("{a} not on same filesystem as {b} (EXDEV)");
    }
    Ok(())
}
pub(crate) fn ensure_same_dev(a: RawFd, b: RawFd, label: &str) -> Result<()> {
    if fstat(a)?.st_dev != fstat(b)?.st_dev {
        bail!("{label} not on same filesystem (EXDEV)");
    }
    Ok(())
}
/// `libc::stat` fields: dev, ino, size, mtime_secs, mtime_nanos.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SourceFingerprint(u64, u64, u64, i64, i64);
impl SourceFingerprint {
    pub(crate) fn from_stat(st: &libc::stat) -> Self {
        Self(
            st.st_dev,
            st.st_ino,
            st.st_size as u64,
            st.st_mtime,
            st.st_mtime_nsec,
        )
    }
}
static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);
pub(crate) fn unique_temp_name(kind: &str) -> OsString {
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    let nanos = elapsed.map_or(0, |d| d.as_nanos());
    let name = format!(".snowstor-{kind}-{}-{nanos}-{seq}.tmp", std::process::id());
    OsString::from(name)
}
pub(crate) fn create_temp_file_at(dir_fd: RawFd, prefix: &str, mode: u32) -> io::Result<TempFile> {
    for _ in 0..16 {
        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let name = OsString::from(format!("{prefix}{}-{seq}.tmp", std::process::id()));
        let c = component_cstr(&name)?;
        match owned(unsafe { libc::openat(dir_fd, c.as_ptr(), TEMP_FLAGS, mode as libc::mode_t) }) {
            Ok(fd) => return Ok((File::from(fd), name)),
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(err),
        }
    }
    Err(io_err(ErrorKind::AlreadyExists, "no unique temp name"))
}
pub(crate) fn copy_or_clone_fd(src: &File, dst: &File) -> io::Result<IngestMethod> {
    if clone_fd(src, dst) {
        return Ok(IngestMethod::Reflink);
    }
    stream_fd(src, dst)?;
    Ok(IngestMethod::Copy)
}
pub(crate) fn hash_file_sha256(file: &mut File) -> io::Result<(BlobHash, u64)> {
    file.seek(SeekFrom::Start(0))?;
    let (hex, size) = stream(|b, _| read_buf(file, b), |_, _| Ok(()))?;
    let hash = BlobHash::new(HashAlgorithm::Sha256, &hex)
        .map_err(|err| io::Error::other(err.to_string()))?;
    Ok((hash, size))
}
pub(crate) fn remove_dir_tree_nofollow(parent_fd: RawFd, name: &OsStr) -> io::Result<()> {
    let st = match fstatat_nofollow(parent_fd, name) {
        Ok(st) => st,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err),
    };
    if mode_is_dir(&st) {
        let dir_fd = openat_dir_nofollow(parent_fd, name)?;
        for entry in read_dir_names(dir_fd.as_raw_fd())? {
            remove_dir_tree_nofollow(dir_fd.as_raw_fd(), &entry)?;
        }
    }
    match unlinkat(parent_fd, name, mode_is_dir(&st)) {
        Err(err) if err.kind() != ErrorKind::NotFound => Err(err),
        _ => Ok(()),
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestMethod {
    Deduplicated,
    Reflink,
    Copy,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PutOutcome {
    pub method: IngestMethod,
    pub size: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalIngestOptions {
    pub allow_reflink: bool,
    pub verify_existing_hash: bool,
}
type Opts = LocalIngestOptions;
type TempFile = (File, OsString);
impl Default for LocalIngestOptions {
    fn default() -> Self {
        Self {
            allow_reflink: true,
            verify_existing_hash: false,
        }
    }
}
/// Removes the staging file (second field) on drop unless `disarm` is called after publish.
struct StagingGuard<'a>(&'a BlobStore, Option<OsString>);
impl StagingGuard<'_> {
    fn disarm(&mut self) {
        self.1 = None;
    }
}
impl Drop for StagingGuard<'_> {
    fn drop(&mut self) {
        if let Some(name) = self.1.take() {
            let _ = unlinkat(self.0.staging_fd(), &name, false);
        }
    }
}
#[derive(Debug)]
pub struct BlobStore {
    data_root: PathBuf,
    blobs_root: PathBuf,
    staging_root: PathBuf,
    blobs_fd: OwnedFd,
    staging_fd: OwnedFd,
    dev: u64,
}
fn open_parts(data_root: &Path, create: bool) -> Result<(OwnedFd, OwnedFd)> {
    let data_fd = open_dir_nofollow(data_root)
        .map_err(|err| anyhow!("failed to open data root {}: {err}", data_root.display()))?;
    let open = |name: &str| {
        let res = if create {
            open_or_create_dir_chain(data_fd.as_raw_fd(), &[name], 0o755)
        } else {
            openat_dir_nofollow(data_fd.as_raw_fd(), OsStr::new(name))
        };
        let verb = if create { "open or create" } else { "open" };
        res.map_err(|err| anyhow!("failed to {verb} {}/{name}: {err}", data_root.display()))
    };
    Ok((open("blobs")?, open("staging")?))
}
// Generate one-line accessor methods.
macro_rules! getter {
    ($vis:vis fn $name:ident($s:ident) -> $ty:ty { $expr:expr }) => {
        $vis fn $name(&$s) -> $ty { $expr }
    };
}
impl BlobStore {
    pub fn new(data_root: impl Into<PathBuf>) -> Result<Self> {
        let data_root = data_root.into();
        fs::create_dir_all(&data_root)
            .map_err(|err| anyhow!("failed to create data root {}: {err}", data_root.display()))?;
        let (blobs, staging) = open_parts(&data_root, true)?;
        Self::from_parts(data_root, blobs, staging)
    }
    pub fn open_existing(data_root: impl Into<PathBuf>) -> Result<Self> {
        let data_root = data_root.into();
        let (blobs, staging) = open_parts(&data_root, false)?;
        Self::from_parts(data_root, blobs, staging)
    }
    fn from_parts(data_root: PathBuf, blobs_fd: OwnedFd, staging_fd: OwnedFd) -> Result<Self> {
        ensure_same_dev(blobs_fd.as_raw_fd(), staging_fd.as_raw_fd(), "staging/")?;
        let dev = fstat(blobs_fd.as_raw_fd())?.st_dev;
        let blobs_root = data_root.join("blobs");
        let staging_root = data_root.join("staging");
        Ok(Self {
            data_root,
            blobs_root,
            staging_root,
            blobs_fd,
            staging_fd,
            dev,
        })
    }
    getter! { pub fn data_root(self) -> &Path { &self.data_root } }
    getter! { pub fn blobs_root(self) -> &Path { &self.blobs_root } }
    getter! { pub fn staging_root(self) -> &Path { &self.staging_root } }
    getter! { pub(crate) fn blobs_fd(self) -> RawFd { self.blobs_fd.as_raw_fd() } }
    getter! { pub(crate) fn staging_fd(self) -> RawFd { self.staging_fd.as_raw_fd() } }
    getter! { pub(crate) fn dev(self) -> u64 { self.dev } }
    pub fn blob_path(&self, hash: &BlobHash) -> PathBuf {
        self.blobs_root.join(hash.blob_rel_path())
    }
    pub fn open_blob(&self, hash: &BlobHash) -> Result<File> {
        let (p1, p2, name) = hash.shard_parts();
        let pfd = open_parent_nofollow(self.blobs_fd(), &[p1, p2, name])?;
        Ok(openat_regular_nofollow(pfd.as_raw_fd(), OsStr::new(name))?)
    }
    pub fn stat_blob(&self, hash: &BlobHash) -> io::Result<libc::stat> {
        let (p1, p2, name) = hash.shard_parts();
        let parent = open_parent_nofollow(self.blobs_fd(), &[p1, p2, name])?;
        fstatat_nofollow(parent.as_raw_fd(), OsStr::new(name))
    }
    fn stat_existing_blob(&self, hash: &BlobHash) -> Result<Option<libc::stat>> {
        match self.stat_blob(hash) {
            Ok(st) if mode_is_file(&st) => Ok(Some(st)),
            Ok(_) => bail!("blob target is not a regular file"),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err.into()),
        }
    }
    pub fn blob_exists(&self, hash: &BlobHash) -> Result<bool> {
        Ok(self.stat_existing_blob(hash)?.is_some())
    }
    pub fn verify_blob_sha256(&self, hash: &BlobHash) -> Result<u64> {
        ensure_sha256(hash)?;
        let mut file = self.open_blob(hash)?;
        if !mode_is_file(&fstat(file.as_raw_fd())?) {
            bail!("blob target is not a regular file");
        }
        let (actual, size) = hash_file_sha256(&mut file)?;
        ensure!(&actual == hash, "integrity mismatch: {hash} != {actual}");
        Ok(size)
    }
    fn dedup_outcome(&self, hash: &BlobHash, st: &libc::stat, verify: bool) -> Result<PutOutcome> {
        let size = match verify {
            true => self.verify_blob_sha256(hash)?,
            false => st.st_size as u64,
        };
        let method = IngestMethod::Deduplicated;
        Ok(PutOutcome { method, size })
    }
    fn stage_and_publish(
        &self,
        hash: &BlobHash,
        verify_existing_hash: bool,
        write: impl FnOnce(&mut File) -> Result<(IngestMethod, String, u64)>,
    ) -> Result<PutOutcome> {
        if let Some(st) = self.stat_existing_blob(hash)? {
            return self.dedup_outcome(hash, &st, verify_existing_hash);
        }
        let (mut tmp_file, tmp_name) = create_temp_file_at(self.staging_fd(), ".blob-", 0o600)?;
        let mut guard = StagingGuard(self, Some(tmp_name));
        let (method, actual_hex, size) = write(&mut tmp_file)?;
        if actual_hex != hash.hex() {
            bail!("integrity mismatch: {hash} != sha256-{actual_hex}");
        }
        fchmod_fd(tmp_file.as_raw_fd(), 0o444)?;
        let (p1, p2, file_name) = hash.shard_parts();
        let shard_fd = open_or_create_dir_chain(self.blobs_fd(), &[p1, p2], 0o755)?;
        let (staging, shard) = (self.staging_fd(), shard_fd.as_raw_fd());
        let staged = guard.1.as_deref().expect("staging guard is armed");
        match renameat2_noreplace(staging, staged, shard, OsStr::new(file_name)) {
            Ok(()) => {
                guard.disarm();
                Ok(PutOutcome { method, size })
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                let st = fstatat_nofollow(shard, OsStr::new(file_name))?;
                if !mode_is_file(&st) {
                    bail!("blob target is not a regular file");
                }
                self.dedup_outcome(hash, &st, verify_existing_hash)
            }
            Err(err) => Err(err.into()),
        }
    }
    pub fn put_reader(&self, hash: &BlobHash, mut reader: impl Read) -> Result<PutOutcome> {
        ensure_sha256(hash)?;
        self.stage_and_publish(hash, false, |f| {
            let (hex, size) = stream(|b, _| read_buf(&mut reader, b), |b, o| f.write_all_at(b, o))?;
            Ok((IngestMethod::Copy, hex, size))
        })
    }
    pub fn ingest_local_file(&self, src: &Path, hash: &BlobHash, opts: Opts) -> Result<PutOutcome> {
        ensure_sha256(hash)?;
        let src = open_regular_nofollow(src)
            .map_err(|err| anyhow!("failed to open source file {}: {err}", src.display()))?;
        self.ingest_open_file(&src, hash, opts)
    }
    pub fn ingest_open_file(&self, src: &File, hash: &BlobHash, opts: Opts) -> Result<PutOutcome> {
        ensure_sha256(hash)?;
        if !mode_is_file(&fstat(src.as_raw_fd())?) {
            bail!("source is not a regular file");
        }
        self.stage_and_publish(hash, opts.verify_existing_hash, |tmp_file| {
            if opts.allow_reflink && clone_fd(src, tmp_file) {
                let (actual, size) = hash_file_sha256(tmp_file)?;
                Ok((IngestMethod::Reflink, actual.hex().to_owned(), size))
            } else {
                let (hex, size) = stream_fd(src, tmp_file)?;
                Ok((IngestMethod::Copy, hex, size))
            }
        })
    }
    pub fn syncfs(&self) -> Result<()> {
        let fd = self.blobs_fd.as_raw_fd();
        sys_retry(|| unsafe { libc::syncfs(fd) }).map_err(|err| anyhow!("syncfs failed: {err}"))?;
        Ok(())
    }
}
fn ensure_sha256(hash: &BlobHash) -> Result<()> {
    if hash.algorithm() != HashAlgorithm::Sha256 {
        bail!("unsupported hash algorithm");
    }
    Ok(())
}
