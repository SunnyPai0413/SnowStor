//! 底层文件系统安全原语与本地只读 Blob 仓库（`BlobStore`）。
//! - 管什么：把所有“碰硬盘”的危险操作统一收口到这里，全程用 Linux 目录句柄（dirfd）+ `O_NOFOLLOW` 防路径穿越和软链劫持。
//! - 会改哪里：在 `<data_root>/staging/` 创建临时文件或校验外部同步暂存文件、再原子改名落盘到 `<data_root>/blobs/aa/bb/sha256-...`，
//!   并对外提供目录/硬链接/软链接/改权/改时间/加锁/整盘刷盘原语。
//! - 绝不会碰什么：绝不修改用户源文件权限、绝不对源文件建硬链接、绝不覆盖或改写已有的只读 Blob（`0444`），
//!   也不改已有 Blob 的修改时间（mtime），避免干扰 GC 宽限期判断。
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

// 打开目录专用标志：强制必须是目录（O_DIRECTORY）、不跟软链（O_NOFOLLOW）、子进程不继承句柄（O_CLOEXEC）。
const DIR_FLAGS: libc::c_int = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
// 打开只读文件专用标志：不跟软链（O_NOFOLLOW）；加 O_NONBLOCK 防止遇到 FIFO 管道或设备文件卡死在 open，等打开后立刻 fstat 验身；O_CLOEXEC 防句柄泄露。
const FILE_FLAGS: libc::c_int = O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC;
// 创建暂存文件专用标志：O_CREAT|O_EXCL 让内核确保原本不存在（防撞名和软链劫持），配合 O_NOFOLLOW 和 O_CLOEXEC。
const TEMP_FLAGS: libc::c_int = O_CREAT | O_EXCL | O_RDWR | O_NOFOLLOW | O_CLOEXEC;
// Linux FICLONE ioctl 编号：请求文件系统做写时复制（CoW）零拷贝克隆，支持 Btrfs/XFS 等。
const FICLONE: libc::c_ulong = 0x4004_9409;
const COPY_BUF_LEN: usize = 64 * 1024;

fn io_err(kind: ErrorKind, msg: &'static str) -> io::Error {
    io::Error::new(kind, msg)
}
/// 系统调用被信号（如 Ctrl+C）打断时内核会返回 `EINTR`，自动重试避免误报失败。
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
/// 所有 `*at` 原语只认单个文件名，拒绝空名、`.`、`..`、斜杠 `/` 和 NUL，彻底堵死路径穿越。
fn component_cstr(name: &OsStr) -> io::Result<CString> {
    let b = name.as_bytes();
    let bad = b.is_empty() || b == b"." || b == b".." || b.contains(&b'/') || b.contains(&0);
    if bad {
        return Err(io_err(ErrorKind::InvalidInput, "invalid path component"));
    }
    cstr(name)
}
/// 把 Linux 系统调用返回的裸整数 fd 交给 Rust `OwnedFd` 托管，离开作用域自动 `close`，防止句柄泄漏。
fn owned(fd: libc::c_int) -> io::Result<OwnedFd> {
    (fd >= 0)
        // 调用方刚从内核拿到全新的有效 fd，这里立刻接管其唯一所有权。
        .then(|| unsafe { OwnedFd::from_raw_fd(fd) })
        .ok_or_else(io::Error::last_os_error)
}
fn read_buf<R: Read + ?Sized>(reader: &mut R, buf: &mut [u8]) -> io::Result<usize> {
    retry_eintr(|| reader.read(buf))
}
/// 从偏移 0 开始按 64 KiB 分块单遍流式读写并顺带算 SHA-256，返回 `(hex, 字节数)`。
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
    // 调用 Linux `ioctl(FICLONE)` 尝试零拷贝克隆整个文件；跨盘或 ext4 等不支持的文件系统会返回失败，自动回退普通复制。
    unsafe { libc::ioctl(dst.as_raw_fd(), FICLONE, src.as_raw_fd()) == 0 }
}
fn ensure_regular(file: &File) -> io::Result<()> {
    mode_is_file(&fstat(file.as_raw_fd())?)
        .then_some(())
        .ok_or_else(|| io_err(ErrorKind::InvalidInput, "not a regular file"))
}
/// 按路径打开目录拿到固定句柄（dirfd）：带 `O_DIRECTORY|O_NOFOLLOW`，拒跟软链，供后续 `*at` 操作锚定起点。
pub(crate) fn open_dir_nofollow(path: &Path) -> io::Result<OwnedFd> {
    let c = cstr(path.as_os_str())?;
    // 调用 Linux `open` 锚定根目录句柄，禁止跟随末尾软链。
    owned(unsafe { libc::open(c.as_ptr(), DIR_FLAGS) })
}
/// 沿着已锚定的父目录句柄打开下一级子目录：带 `O_DIRECTORY|O_NOFOLLOW`，防止父目录半路被换成软链。
pub(crate) fn openat_dir_nofollow(fd: RawFd, name: &OsStr) -> io::Result<OwnedFd> {
    let c = component_cstr(name)?;
    // 调用 Linux `openat` 相对父目录句柄向下钻一级，绝不跟随软链。
    owned(unsafe { libc::openat(fd, c.as_ptr(), DIR_FLAGS) })
}
/// 在已锚定的父目录下打开普通文件：带 `O_NOFOLLOW|O_NONBLOCK` 防止卡死在 FIFO 上，打开后立刻 `fstat` 确认是普通文件。
pub(crate) fn openat_regular_nofollow(fd: RawFd, name: &OsStr) -> io::Result<File> {
    let c = component_cstr(name)?;
    // 调用 Linux `openat` 相对父目录句柄打开单个文件，不跟软链且不阻塞设备/管道。
    let file = File::from(owned(unsafe { libc::openat(fd, c.as_ptr(), FILE_FLAGS) })?);
    ensure_regular(&file)?;
    Ok(file)
}
/// 按路径直接打开普通文件（不跟末尾软链、不阻塞 FIFO，并立刻 `fstat` 验明是普通文件）。
pub(crate) fn open_regular_nofollow(path: &Path) -> io::Result<File> {
    let c = cstr(path.as_os_str())?;
    // 调用 Linux `open` 带 `FILE_FLAGS` 打开目标文件，防软链劫持和管道阻塞。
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
/// 沿着根目录句柄逐级无跟随打开 `rel_components` 的父目录（最后一段是叶子文件名，不打开）。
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
/// 对已打开的句柄查内核元数据（设备号/inode/大小/修改时间），绝不再按路径名查，防中途调包。
pub(crate) fn fstat(fd: RawFd) -> io::Result<libc::stat> {
    // 为 C 结构体 `libc::stat` 零初始化栈内存，马上由内核 `fstat` 填满。
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // 调用 Linux `fstat` 查询已锚定句柄的属性。
    sys_retry(|| unsafe { libc::fstat(fd, &mut st) })?;
    Ok(st)
}
/// 按父目录句柄查单个子条目的元数据；`AT_SYMLINK_NOFOLLOW` 保证查的是软链自身而不是目标文件。
pub(crate) fn fstatat_nofollow(fd: RawFd, name: &OsStr) -> io::Result<libc::stat> {
    let c = component_cstr(name)?;
    // 为 `libc::stat` 零初始化栈内存，随后由 `fstatat` 填入结果。
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // 调用 Linux `fstatat(..., AT_SYMLINK_NOFOLLOW)`，绝不跟随软链。
    sys_retry(|| unsafe { libc::fstatat(fd, c.as_ptr(), &mut st, libc::AT_SYMLINK_NOFOLLOW) })?;
    Ok(st)
}
/// 按父目录句柄删除单个文件或空目录（`is_dir` 为真时传 `AT_REMOVEDIR`，只删空目录且永不跟软链）。
pub(crate) fn unlinkat(fd: RawFd, name: &OsStr, is_dir: bool) -> io::Result<()> {
    let c = component_cstr(name)?;
    let flags = if is_dir { libc::AT_REMOVEDIR } else { 0 };
    // 调用 Linux `unlinkat` 只删当前目录里的这一个名字，不追踪软链指向的目标。
    sys_retry(|| unsafe { libc::unlinkat(fd, c.as_ptr(), flags) }).map(|_| ())
}
/// 按父目录句柄创建单个子目录。
pub(crate) fn mkdirat(fd: RawFd, name: &OsStr, mode: u32) -> io::Result<()> {
    let c = component_cstr(name)?;
    // 调用 Linux `mkdirat` 在已锚定的父目录下建目录。
    sys_retry(|| unsafe { libc::mkdirat(fd, c.as_ptr(), mode as libc::mode_t) }).map(|_| ())
}
fn renameat2(a: RawFd, an: &OsStr, b: RawFd, bn: &OsStr, flags: libc::c_uint) -> io::Result<()> {
    let (an, bn) = (component_cstr(an)?, component_cstr(bn)?);
    let (ap, bp) = (an.as_ptr(), bn.as_ptr());
    // 调用 Linux `renameat2` 同盘原子改名；传 `RENAME_NOREPLACE` 时若目标已存在由内核直接报 EEXIST 拒绝覆盖。
    sys_retry(|| unsafe { libc::renameat2(a, ap, b, bp, flags) }).map(|_| ())
}
pub(crate) fn renameat(a: RawFd, an: &OsStr, b: RawFd, bn: &OsStr) -> io::Result<()> {
    renameat2(a, an, b, bn, 0)
}
/// 原子改名且绝不覆盖已有目标（`RENAME_NOREPLACE`），用来守住只读 Blob 不可被替换的底线。
pub(crate) fn renameat2_noreplace(a: RawFd, an: &OsStr, b: RawFd, bn: &OsStr) -> io::Result<()> {
    renameat2(a, an, b, bn, libc::RENAME_NOREPLACE)
}
/// 在同盘两个目录句柄之间建硬链接（flags=0 不跟软链），仅用于把只读 Blob 投影到 `views/`。
pub(crate) fn hardlinkat(old_fd: RawFd, old: &OsStr, new_fd: RawFd, new: &OsStr) -> io::Result<()> {
    let (old_c, new_c) = (component_cstr(old)?, component_cstr(new)?);
    let (o, n) = (old_c.as_ptr(), new_c.as_ptr());
    // 调用 Linux `linkat` 建立同盘硬链接，跨盘会由内核返回 EXDEV。
    sys_retry(|| unsafe { libc::linkat(old_fd, o, new_fd, n, 0) }).map(|_| ())
}
/// 在父目录句柄下原样创建一条软链接（不要求目标存在，支持悬空链接）。
pub(crate) fn symlinkat(target: &OsStr, dir_fd: RawFd, name: &OsStr) -> io::Result<()> {
    let target_c = cstr(target)?;
    let name_c = component_cstr(name)?;
    // 调用 Linux `symlinkat` 原样落盘软链目标文本。
    sys_retry(|| unsafe { libc::symlinkat(target_c.as_ptr(), dir_fd, name_c.as_ptr()) }).map(|_| ())
}
/// 读取软链里存的原始目标路径（不跟随目标）；缓冲区不够长时翻倍扩容，上限 64 KiB。
pub(crate) fn readlinkat(dir_fd: RawFd, name: &OsStr) -> io::Result<OsString> {
    let c = component_cstr(name)?;
    let mut buf = vec![0u8; 4096];
    loop {
        let ptr = buf.as_mut_ptr().cast::<libc::c_char>();
        // 调用 Linux `readlinkat` 只读软链自身指向的文本内容。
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
/// 复制一份目录句柄并设上 `CLOEXEC` 标记，方便逐级向下钻目录时拥有独立可关闭的句柄。
pub(crate) fn dup_cloexec(fd: RawFd) -> io::Result<OwnedFd> {
    // 调用 Linux `fcntl(F_DUPFD_CLOEXEC)` 复制句柄并防子进程继承。
    owned(unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) })
}
pub(crate) fn read_dir_names(dir_fd: RawFd) -> io::Result<Vec<OsString>> {
    let mut names = fs::read_dir(format!("/proc/self/fd/{dir_fd}"))?
        .map(|e| e.map(|e| e.file_name()))
        .collect::<io::Result<Vec<_>>>()?;
    names.sort();
    Ok(names)
}
pub(crate) fn fchown_fd(fd: RawFd, uid: u32, gid: u32) -> io::Result<()> {
    sys_retry(|| unsafe { libc::fchown(fd, uid, gid) }).map(|_| ())
}
/// 相当于相对父目录句柄执行 lchown，绝不修改链接目标。
pub(crate) fn fchownat_nofollow(fd: RawFd, name: &OsStr, uid: u32, gid: u32) -> io::Result<()> {
    let c = component_cstr(name)?;
    sys_retry(|| unsafe { libc::fchownat(fd, c.as_ptr(), uid, gid, libc::AT_SYMLINK_NOFOLLOW) })
        .map(|_| ())
}
/// 直接改已打开句柄的权限位（如把暂存 Blob 锁定成 `0444`），绝不按路径名改权，防软链劫持。
pub(crate) fn fchmod_fd(fd: RawFd, mode: u32) -> io::Result<()> {
    // 调用 Linux `fchmod` 按 fd 修改权限。
    sys_retry(|| unsafe { libc::fchmod(fd, mode as libc::mode_t) }).map(|_| ())
}
/// 直接改已打开句柄的访问/修改时间（用于导出还原 mtime），同样避免按路径名被调包。
pub(crate) fn futimens_fd(fd: RawFd, secs: i64, nsec: i64) -> io::Result<()> {
    // 零初始化 `timespec` 结构体，再填入目标秒与纳秒。
    let mut ts: libc::timespec = unsafe { std::mem::zeroed() };
    ts.tv_sec = secs as _;
    ts.tv_nsec = nsec as _;
    // 调用 Linux `futimens` 同时设置 atime 和 mtime。
    sys_retry(|| unsafe { libc::futimens(fd, [ts, ts].as_ptr()) }).map(|_| ())
}
/// 只还原软链自身的 mtime，即使链接悬空也无需解析目标。
pub(crate) fn utimensat_nofollow(fd: RawFd, name: &OsStr, secs: i64, nsec: i64) -> io::Result<()> {
    let c = component_cstr(name)?;
    let times = [
        libc::timespec {
            tv_sec: 0,
            tv_nsec: libc::UTIME_OMIT,
        },
        libc::timespec {
            tv_sec: secs,
            tv_nsec: nsec,
        },
    ];
    sys_retry(|| unsafe {
        libc::utimensat(fd, c.as_ptr(), times.as_ptr(), libc::AT_SYMLINK_NOFOLLOW)
    })
    .map(|_| ())
}
/// 刷新已打开的文件或目录句柄，让改名后的目录项也落盘。
pub(crate) fn fsync_fd(fd: RawFd) -> io::Result<()> {
    sys_retry(|| unsafe { libc::fsync(fd) }).map(|_| ())
}
/// 对已打开的仓库目录句柄上 Linux 协作锁（`LOCK_EX` 写独占 / `LOCK_SH` 读共享），防止 GC 与入库互撞。
pub(crate) fn flock_fd(fd: RawFd, exclusive: bool) -> io::Result<()> {
    let op = if exclusive { LOCK_EX } else { LOCK_SH };
    // 调用 Linux `flock` 获取阻塞式进程锁，被信号打断自动重试。
    sys_retry(|| unsafe { libc::flock(fd, op) }).map(|_| ())
}
// 通过 `st_mode & S_IFMT` 类型掩码判断文件是目录、软链还是普通文件，比按扩展名或路径判断更可靠。
pub(crate) fn mode_is_dir(st: &libc::stat) -> bool {
    (st.st_mode & libc::S_IFMT) == libc::S_IFDIR
}
pub(crate) fn mode_is_symlink(st: &libc::stat) -> bool {
    (st.st_mode & libc::S_IFMT) == libc::S_IFLNK
}
pub(crate) fn mode_is_file(st: &libc::stat) -> bool {
    (st.st_mode & libc::S_IFMT) == libc::S_IFREG
}
/// `ELOOP`（撞见 `O_NOFOLLOW` 软链）和 `ENOTDIR`（撞见 `O_DIRECTORY` 非目录）是内核帮我们拦下越界时的错误码。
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
/// 记录源文件的 7 项内核身份指纹（设备号、inode、字节大小、mtime 和 ctime 各自的秒与纳秒），用于 Dropzone 删源前确认文件没被动过。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SourceFingerprint(u64, u64, u64, i64, i64, i64, i64);
impl SourceFingerprint {
    pub(crate) fn from_stat(st: &libc::stat) -> Self {
        Self(
            st.st_dev,
            st.st_ino,
            st.st_size as u64,
            st.st_mtime,
            st.st_mtime_nsec,
            st.st_ctime,
            st.st_ctime_nsec,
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
/// 在已锚定的目录下排他创建临时文件（`O_CREAT|O_EXCL|O_NOFOLLOW`），撞名自动换号重试最多 16 次。
pub(crate) fn create_temp_file_at(dir_fd: RawFd, prefix: &str, mode: u32) -> io::Result<TempFile> {
    for _ in 0..16 {
        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let name = OsString::from(format!("{prefix}{}-{seq}.tmp", std::process::id()));
        let c = component_cstr(&name)?;
        // 调用 Linux `openat` 带 `TEMP_FLAGS` 确保新文件原本不存在且不是软链，杜绝临时文件劫持。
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
        // 导出可能在收尾或发布时失败。清理前恢复私有目录的访问权限，
        // 否则普通用户无法打开 0000 目录，或删除 0500 目录中的子项。
        if st.st_mode & 0o700 != 0o700 && st.st_uid == unsafe { libc::geteuid() } {
            let c = component_cstr(name)?;
            sys_retry(|| unsafe {
                libc::fchmodat(parent_fd, c.as_ptr(), 0o700, libc::AT_SYMLINK_NOFOLLOW)
            })?;
        }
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
/// 暂存文件自动清理守卫：只有原子发布成功后调用 `disarm()` 才会撤防；
/// 中途只要校验失败、报错或并发撞名提前退出，`Drop` 会自动把 `staging/` 里留下的临时文件删干净。
struct StagingGuard<'a>(&'a BlobStore, Option<OsString>);
impl StagingGuard<'_> {
    fn disarm(&mut self) {
        self.1 = None;
    }
}
/// 退出作用域时若仍处于布防状态，自动按 `staging_fd` 删掉半成品临时文件，防止把暂存区塞满。
impl Drop for StagingGuard<'_> {
    fn drop(&mut self) {
        if let Some(name) = self.1.take() {
            // `Drop` 中不能抛错；就算清理失败（比如文件已被删或磁盘脱机）也无数据风险，残余文件日后由 GC 回收。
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
// 生成单行只读访问器，减少重复样板。
macro_rules! getter {
    ($vis:vis fn $name:ident($s:ident) -> $ty:ty { $expr:expr }) => {
        $vis fn $name(&$s) -> $ty { $expr }
    };
}
pub(crate) struct PreparedBlob {
    hash: BlobHash,
    fingerprint: SourceFingerprint,
}

impl BlobStore {
    pub(crate) fn check_blob_size(&self, hash: &BlobHash, size: u64) -> Result<bool> {
        let Some(st) = self.stat_existing_blob(hash)? else {
            return Ok(false);
        };
        ensure!(
            st.st_dev == self.dev() && st.st_size as u64 == size,
            "blob {hash} device or size mismatch"
        );
        Ok(true)
    }

    /// 不持仓库锁。分片路径只能由校验过的哈希生成，拒绝软链、跨盘和硬链接别名。
    pub(crate) fn prepare_incoming_blob(
        &self,
        root: RawFd,
        hash: &BlobHash,
        size: u64,
    ) -> Result<PreparedBlob> {
        ensure_sha256(hash)?;
        ensure_same_dev(self.blobs_fd(), root, "incoming directory")?;
        let (a, b, name) = hash.shard_parts();
        let parent = open_parent_nofollow(root, &[a, b, name])?;
        let (dir, leaf) = (parent.as_raw_fd(), OsStr::new(name));
        let mut file = openat_regular_nofollow(dir, leaf)?;
        let fd = file.as_raw_fd();
        let st = fstat(fd)?;
        ensure!(
            st.st_dev == self.dev() && st.st_nlink == 1,
            "unsafe incoming blob {hash}"
        );
        let discard = |expected: SourceFingerprint| -> Result<()> {
            ensure!(
                SourceFingerprint::from_stat(&fstatat_nofollow(dir, leaf)?) == expected,
                "incoming blob changed: {hash}"
            );
            Ok(unlinkat(dir, leaf, false)?)
        };
        if st.st_size as u64 != size {
            discard(SourceFingerprint::from_stat(&st))?;
            bail!("incoming size mismatch for {hash}");
        }
        fchmod_fd(fd, 0o400)?;
        fsync_fd(fd)?;
        let before = SourceFingerprint::from_stat(&fstat(fd)?);
        let (actual, len) = hash_file_sha256(&mut file)?;
        ensure!(
            SourceFingerprint::from_stat(&fstat(fd)?) == before,
            "incoming blob changed: {hash}"
        );
        if actual != *hash || len != size {
            discard(before)?;
            bail!("incoming integrity mismatch for {hash}: got {actual}");
        }
        fchmod_fd(fd, 0o444)?;
        let now = chrono::Utc::now();
        futimens_fd(fd, now.timestamp(), now.timestamp_subsec_nanos().into())?;
        Ok(PreparedBlob {
            hash: hash.clone(),
            fingerprint: SourceFingerprint::from_stat(&fstat(fd)?),
        })
    }

    pub(crate) fn promote_prepared_blob(&self, root: RawFd, prepared: &PreparedBlob) -> Result<()> {
        let hash = &prepared.hash;
        let (a, b, name) = hash.shard_parts();
        let src = open_parent_nofollow(root, &[a, b, name])?;
        let dst = open_or_create_dir_chain(self.blobs_fd(), &[a, b], 0o755)?;
        let (dir, leaf) = (src.as_raw_fd(), OsStr::new(name));
        let st = fstatat_nofollow(dir, leaf)?;
        ensure!(
            mode_is_file(&st) && SourceFingerprint::from_stat(&st) == prepared.fingerprint,
            "incoming blob changed before promotion: {hash}"
        );
        match renameat2_noreplace(dir, leaf, dst.as_raw_fd(), leaf) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                ensure!(
                    self.check_blob_size(hash, st.st_size as u64)?,
                    "missing blob {hash}"
                );
                unlinkat(dir, leaf, false)?;
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }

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
    /// 把一份内容安全落盘到只读 Blob 仓库的核心主流程：
    /// 1. 先查 `blobs/aa/bb/<hash>` 是否已存在普通文件：命中则直接去重（Dropzone 传 `verify_existing_hash=true` 会重算 SHA-256 确认旧 Blob 没坏，且绝不改其 mtime）。
    /// 2. 未命中则在 `staging/` 建 `0600` 排他临时文件，并挂上 `StagingGuard` 防半成品泄露。
    /// 3. 写入内容并核对实际 SHA-256 与预期 `hash` 完全一致，不等立刻报错。
    /// 4. 用 `fchmod` 把临时文件锁成 `0444` 只读，再确保两级分片目录 `aa/bb/` 存在。
    /// 5. 用 `renameat2(RENAME_NOREPLACE)` 原子发布到 `blobs/`：成功则解除 `StagingGuard`；若并发撞见已存在（EEXIST），绝不覆盖，改走去重校验（临时文件自动清理）。
    ///
    /// 中途报错或断电状态：原子改名前失败或断电，`blobs/` 完好不动，残余临时文件由 `StagingGuard` 或日后 GC 清理；改名一旦成功，落盘的就是完整校验过的只读文件。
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
    /// 从已经打开的源文件句柄安全入库 Blob 的主流程：
    /// 1. 确认算法为 SHA-256，并用 `fstat` 再次确认传入句柄是普通文件。
    /// 2. 调用 `stage_and_publish`：允许时先试 `FICLONE` 写时复制克隆，克隆成功后必须全量重算 SHA-256 验真；
    ///    不支持克隆则回退 64 KiB 单遍流式复制，边写边算 SHA-256。
    /// 3. 原子发布到 `blobs/`；全程只读源文件，永不改源权限也不建硬链接。
    ///
    /// 中途报错或断电状态：源文件丝毫不受影响，已有 Blob 不会被覆盖，未发布的临时文件会自动清理或由 GC 回收。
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
    /// 对 `blobs/` 所在文件系统执行一次整盘落盘刷新（绝不刷 `data_root`，避免 `blobs/` 独立挂载时刷错盘）。
    /// 入库每批末尾只刷这一次，不做逐文件 `fsync`，兼顾吞吐和“提交 SQLite 前 Blob 已落盘”的持久化顺序。
    pub fn syncfs(&self) -> Result<()> {
        let fd = self.blobs_fd.as_raw_fd();
        // 调用 Linux `syncfs` 把 `blobs_fd` 所属整个挂载点的脏页刷入持久存储。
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incoming_swapped_after_hash_is_not_published() {
        let dir = tempfile::tempdir().unwrap();
        let store = BlobStore::new(dir.path()).unwrap();
        let root = dir.path().join("incoming");
        let hash = BlobHash::sha256_from_bytes(b"good");
        let path = root.join(hash.blob_rel_path());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, b"good").unwrap();
        let fd = open_dir_nofollow(&root).unwrap();
        let prepared = store
            .prepare_incoming_blob(fd.as_raw_fd(), &hash, 4)
            .unwrap();
        fs::rename(&path, root.join("original")).unwrap();
        fs::write(&path, b"evil").unwrap();
        assert!(store
            .promote_prepared_blob(fd.as_raw_fd(), &prepared)
            .is_err());
        assert!(!store.blob_exists(&hash).unwrap());
        assert_eq!(fs::read(&path).unwrap(), b"evil");
    }

    #[test]
    fn source_fingerprint_includes_ctime_seconds_and_nanoseconds() {
        let file = tempfile::tempfile().unwrap();
        let mut st = fstat(file.as_raw_fd()).unwrap();
        let original = SourceFingerprint::from_stat(&st);
        st.st_ctime += 1;
        assert_ne!(original, SourceFingerprint::from_stat(&st));
        st.st_ctime -= 1;
        st.st_ctime_nsec ^= 1;
        assert_ne!(original, SourceFingerprint::from_stat(&st));
    }

    #[test]
    fn source_fingerprint_detects_same_size_rewrite_with_restored_mtime() {
        let file = tempfile::tempfile().unwrap();
        let fd = file.as_raw_fd();
        file.write_all_at(b"old", 0).unwrap();
        let before = fstat(fd).unwrap();
        let original = SourceFingerprint::from_stat(&before);

        // 文件系统的时间戳精度各异，若仍在同一刻度就稍等再改写。
        let start = std::time::Instant::now();
        let mut after = loop {
            file.write_all_at(b"new", 0).unwrap();
            futimens_fd(fd, before.st_mtime, before.st_mtime_nsec).unwrap();
            let st = fstat(fd).unwrap();
            if (st.st_ctime, st.st_ctime_nsec) != (before.st_ctime, before.st_ctime_nsec) {
                break st;
            }
            assert!(start.elapsed() < std::time::Duration::from_secs(2));
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        assert_ne!(original, SourceFingerprint::from_stat(&after));
        // 抹去 ctime 差异后，原来的五项应完全相同。
        after.st_ctime = before.st_ctime;
        after.st_ctime_nsec = before.st_ctime_nsec;
        assert_eq!(original, SourceFingerprint::from_stat(&after));
    }
}
