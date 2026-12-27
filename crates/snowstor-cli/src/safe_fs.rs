//! Small directory-fd-relative helpers used to avoid symlink/TOCTOU escapes.
//!
//! All operations resolve a single path component relative to an already-open
//! directory descriptor with `O_NOFOLLOW`, so replacing an intermediate path
//! component (or the final entry) with a symlink can never redirect the
//! operation outside the anchored directory tree.

use std::ffi::{CStr, CString, OsStr, OsString};
use std::io;
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::Path;

fn cstring(name: &OsStr) -> io::Result<CString> {
    CString::new(name.as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path component contains NUL"))
}

fn open_dir_flags() -> libc::c_int {
    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC
}

/// Open an absolute/relative path as a directory without following a final
/// symlink (`O_DIRECTORY | O_NOFOLLOW`).
pub(crate) fn open_dir_nofollow(path: &Path) -> io::Result<OwnedFd> {
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
    // SAFETY: `c_path` is a valid NUL-terminated C string and the return value
    // is checked before taking ownership.
    let fd = unsafe { libc::open(c_path.as_ptr(), open_dir_flags()) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a fresh non-negative descriptor owned by us.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// Open a single child directory relative to `parent_fd` without following a
/// symlink (`openat` + `O_DIRECTORY | O_NOFOLLOW`).
pub(crate) fn openat_dir_nofollow(parent_fd: RawFd, name: &OsStr) -> io::Result<OwnedFd> {
    let c_name = cstring(name)?;
    // SAFETY: `parent_fd` is an open directory fd, `c_name` is NUL-terminated,
    // and the return value is checked before taking ownership.
    let fd = unsafe { libc::openat(parent_fd, c_name.as_ptr(), open_dir_flags()) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a fresh non-negative descriptor owned by us.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// `fstatat(parent_fd, name, AT_SYMLINK_NOFOLLOW)`.
pub(crate) fn fstatat_nofollow(parent_fd: RawFd, name: &OsStr) -> io::Result<libc::stat> {
    let c_name = cstring(name)?;
    // SAFETY: zeroed `libc::stat` is a valid POD value that `fstatat` fills in.
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `parent_fd` is valid, `c_name` is NUL-terminated, and `stat` is
    // a valid out pointer.
    let rc = unsafe {
        libc::fstatat(
            parent_fd,
            c_name.as_ptr(),
            &mut stat,
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(stat)
}

/// `unlinkat(parent_fd, name, 0 | AT_REMOVEDIR)`. Never follows symlinks.
pub(crate) fn unlinkat(parent_fd: RawFd, name: &OsStr, directory: bool) -> io::Result<()> {
    let c_name = cstring(name)?;
    let flags = if directory { libc::AT_REMOVEDIR } else { 0 };
    // SAFETY: `parent_fd` is valid and `c_name` is NUL-terminated.
    let rc = unsafe { libc::unlinkat(parent_fd, c_name.as_ptr(), flags) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// `mkdirat(parent_fd, name, mode)`.
pub(crate) fn mkdirat(parent_fd: RawFd, name: &OsStr, mode: u32) -> io::Result<()> {
    let c_name = cstring(name)?;
    // SAFETY: `parent_fd` is valid and `c_name` is NUL-terminated.
    let rc = unsafe { libc::mkdirat(parent_fd, c_name.as_ptr(), mode as libc::mode_t) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// `renameat(old_parent_fd, old_name, new_parent_fd, new_name)`.
pub(crate) fn renameat(
    old_parent_fd: RawFd,
    old_name: &OsStr,
    new_parent_fd: RawFd,
    new_name: &OsStr,
) -> io::Result<()> {
    let c_old = cstring(old_name)?;
    let c_new = cstring(new_name)?;
    // SAFETY: both directory fds are valid and both names are NUL-terminated.
    let rc =
        unsafe { libc::renameat(old_parent_fd, c_old.as_ptr(), new_parent_fd, c_new.as_ptr()) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// `renameat2(old_parent_fd, old_name, new_parent_fd, new_name, RENAME_NOREPLACE)`.
///
/// Fails with `EEXIST` instead of replacing an existing destination name,
/// which lets callers move a leaf to a private quarantine name and restore it
/// without ever overwriting a concurrently created entry.
pub(crate) fn renameat2_noreplace(
    old_parent_fd: RawFd,
    old_name: &OsStr,
    new_parent_fd: RawFd,
    new_name: &OsStr,
) -> io::Result<()> {
    let c_old = cstring(old_name)?;
    let c_new = cstring(new_name)?;
    // SAFETY: both directory fds are valid and both names are NUL-terminated.
    let rc = unsafe {
        libc::renameat2(
            old_parent_fd,
            c_old.as_ptr(),
            new_parent_fd,
            c_new.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// Open a single file entry relative to `parent_fd` without following a final
/// symlink (`O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC`).
///
/// `O_NONBLOCK` keeps a concurrent swap to a FIFO from blocking; the caller
/// must inspect the returned descriptor with [`fstat_fd`] and reject anything
/// that is not a regular file.
pub(crate) fn openat_file_nofollow(parent_fd: RawFd, name: &OsStr) -> io::Result<OwnedFd> {
    let c_name = cstring(name)?;
    let flags = libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC;
    // SAFETY: `parent_fd` is an open directory fd, `c_name` is NUL-terminated,
    // and the return value is checked before taking ownership.
    let fd = unsafe { libc::openat(parent_fd, c_name.as_ptr(), flags) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is a fresh non-negative descriptor owned by us.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// `fstat(fd)` for a descriptor returned by `openat*`.
pub(crate) fn fstat_fd(fd: RawFd) -> io::Result<libc::stat> {
    // SAFETY: zeroed `libc::stat` is a valid POD value that `fstat` fills in.
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is an open descriptor and `stat` is a valid out pointer.
    let rc = unsafe { libc::fstat(fd, &mut stat) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(stat)
}

/// Hardlink `old_name` inside `old_parent_fd` to `new_name` inside
/// `new_parent_fd` without following a symlink at the source
/// (`linkat(..., flags = 0)`).
pub(crate) fn hardlinkat(
    old_parent_fd: RawFd,
    old_name: &OsStr,
    new_parent_fd: RawFd,
    new_name: &OsStr,
) -> io::Result<()> {
    let c_old = cstring(old_name)?;
    let c_new = cstring(new_name)?;
    // SAFETY: both directory fds are valid and both names are NUL-terminated.
    let rc = unsafe {
        libc::linkat(
            old_parent_fd,
            c_old.as_ptr(),
            new_parent_fd,
            c_new.as_ptr(),
            0,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// `symlinkat(target, parent_fd, name)`.
pub(crate) fn symlinkat(target: &OsStr, parent_fd: RawFd, name: &OsStr) -> io::Result<()> {
    let c_target = cstring(target)?;
    let c_name = cstring(name)?;
    // SAFETY: `c_target` and `c_name` are NUL-terminated and `parent_fd` is an
    // open directory descriptor.
    let rc = unsafe { libc::symlinkat(c_target.as_ptr(), parent_fd, c_name.as_ptr()) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// `readlinkat(parent_fd, name)` returning the raw link target.
pub(crate) fn readlinkat(parent_fd: RawFd, name: &OsStr) -> io::Result<OsString> {
    let c_name = cstring(name)?;
    let mut buffer = vec![0u8; 256];
    loop {
        // SAFETY: `parent_fd` is valid, `c_name` is NUL-terminated, and
        // `buffer` is a writable allocation of `buffer.len()` bytes.
        let len = unsafe {
            libc::readlinkat(
                parent_fd,
                c_name.as_ptr(),
                buffer.as_mut_ptr().cast::<libc::c_char>(),
                buffer.len(),
            )
        };
        if len < 0 {
            return Err(io::Error::last_os_error());
        }
        let len = len as usize;
        if len < buffer.len() {
            buffer.truncate(len);
            return Ok(OsString::from_vec(buffer));
        }
        let next_len = buffer.len().checked_mul(2).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "symlink target is unreasonably long",
            )
        })?;
        buffer.resize(next_len, 0);
    }
}

/// Duplicate an open descriptor with `F_DUPFD_CLOEXEC`.
pub(crate) fn dup_cloexec(fd: RawFd) -> io::Result<OwnedFd> {
    // SAFETY: `fd` is a valid open descriptor and `fcntl` only duplicates it.
    let dup_fd = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
    if dup_fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `dup_fd` is a fresh non-negative descriptor owned by us.
    Ok(unsafe { OwnedFd::from_raw_fd(dup_fd) })
}

/// List the entries of an open directory fd (excluding `.` and `..`) sorted by
/// their raw names. The directory content is read through a duplicated fd so
/// the caller's descriptor stays usable.
pub(crate) fn read_dir_names(dir_fd: RawFd) -> io::Result<Vec<OsString>> {
    // SAFETY: `dir_fd` is a valid open descriptor.
    let dup_fd = unsafe { libc::fcntl(dir_fd, libc::F_DUPFD_CLOEXEC, 0) };
    if dup_fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `dup_fd` is a fresh descriptor and `fdopendir` takes ownership on
    // success; on failure we close it ourselves below.
    let dir = unsafe { libc::fdopendir(dup_fd) };
    if dir.is_null() {
        let err = io::Error::last_os_error();
        // SAFETY: `dup_fd` was not consumed by a successful `fdopendir`.
        unsafe {
            libc::close(dup_fd);
        }
        return Err(err);
    }

    struct DirStream(*mut libc::DIR);
    impl Drop for DirStream {
        fn drop(&mut self) {
            // SAFETY: `self.0` is a valid DIR pointer returned by `fdopendir`.
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
    let stream = DirStream(dir);

    let mut names = Vec::new();
    loop {
        // SAFETY: `errno` is thread-local; resetting it distinguishes end of
        // directory (NULL with errno == 0) from a read error.
        unsafe {
            *libc::__errno_location() = 0;
        }
        // SAFETY: `stream.0` is a valid DIR pointer.
        let entry = unsafe { libc::readdir(stream.0) };
        if entry.is_null() {
            let err = io::Error::last_os_error();
            if err.raw_os_error().unwrap_or(0) == 0 {
                break;
            }
            return Err(err);
        }
        // SAFETY: `readdir` returned a non-null entry whose `d_name` is a
        // NUL-terminated byte string.
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        let bytes = name.to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        names.push(OsString::from_vec(bytes.to_vec()));
    }
    names.sort();
    Ok(names)
}

pub(crate) fn mode_is_dir(stat: &libc::stat) -> bool {
    (stat.st_mode & libc::S_IFMT) == libc::S_IFDIR
}

pub(crate) fn mode_is_symlink(stat: &libc::stat) -> bool {
    (stat.st_mode & libc::S_IFMT) == libc::S_IFLNK
}

pub(crate) fn mode_is_file(stat: &libc::stat) -> bool {
    (stat.st_mode & libc::S_IFMT) == libc::S_IFREG
}
